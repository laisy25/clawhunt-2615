"""采集 worker：从 Redis Stream 批量取数，COPY 进 track_event。

流程：
1. XREADGROUP 批量拿消息（默认 20 条 / 次）；
2. 每条消息一个事务：建 TEMP 表 → COPY 灌入 → INSERT ... ON CONFLICT DO NOTHING；
3. 成功 XACK；失败按指数退避重试，超过上限写死信流并告警，再 XACK，
   避免同一条坏消息把消费组卡死；
4. 启动时先接管本组 pending（崩溃遗留），再读新消息。

去重：track_event 上 (org_id, event_id) 唯一，重投/重试都不会产生重复行。
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
import urllib.request
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

from sqlalchemy import text
from sqlalchemy.engine import Engine

from app.models import COPY_COLUMNS
from app.queue import Queue, QueueUnavailable

log = logging.getLogger("track.worker")

COPY_STAGE = "track_event_stage"
COPY_SQL = f"COPY {COPY_STAGE} ({', '.join(COPY_COLUMNS)}) FROM STDIN"
INSERT_SQL = f"""
INSERT INTO track_event ({', '.join(COPY_COLUMNS)})
SELECT {', '.join(COPY_COLUMNS)} FROM {COPY_STAGE}
ON CONFLICT (org_id, event_id) DO NOTHING
"""


@dataclass
class WorkerStats:
    messages: int = 0
    written: int = 0
    failed_attempts: int = 0
    dead_lettered: int = 0


def _parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def build_rows(message: dict[str, Any]) -> list[tuple[Any, ...]]:
    """把一条队列消息展开成 COPY 行（列顺序与 COPY_COLUMNS 一致）。"""
    received_at = _parse_dt(message["received_at"])
    assert received_at is not None
    org_id = uuid.UUID(message["org_id"])
    site_id = uuid.UUID(message["site_id"]) if message.get("site_id") else None
    contact_id = uuid.UUID(message["contact_id"]) if message.get("contact_id") else None
    ip_hash = message["ip_hash"]
    device = json.dumps(message.get("device") or {}, ensure_ascii=False)
    rows: list[tuple[Any, ...]] = []
    for event in message["events"]:
        client_ts = _parse_dt(event.get("client_ts"))
        anon_raw = event.get("anon_id")
        rows.append(
            (
                uuid.UUID(event["id"]),
                org_id,
                site_id,
                event["event_id"],
                event["event_name"],
                contact_id,
                uuid.UUID(anon_raw) if anon_raw else None,
                message["sdk_version"],
                message["app_version"],
                device,
                json.dumps(event.get("props") or {}, ensure_ascii=False),
                client_ts,
                bool(event.get("ts_corrected", False)),
                received_at,
                ip_hash,
                received_at,  # created_at
                None,  # created_by
                received_at,  # updated_at
                None,  # deleted_at
            )
        )
    return rows


def write_batch(engine: Engine, message: dict[str, Any]) -> int:
    """COPY 批量入库，返回实际新增行数。

    先 COPY 到 TEMP 表（COPY 不能直接 ON CONFLICT），再用 INSERT ... SELECT
    带唯一键去重；整个动作一个事务，失败则整批回滚，消息保留在 pending 里。
    """
    rows = build_rows(message)
    if not rows:
        return 0
    with engine.begin() as conn:
        conn.execute(
            text(
                f"CREATE TEMP TABLE {COPY_STAGE} "
                f"(LIKE track_event INCLUDING DEFAULTS) ON COMMIT DROP"
            )
        )
        raw_conn = conn.connection.driver_connection
        with raw_conn.cursor() as cur:
            with cur.copy(COPY_SQL) as copy:
                for row in rows:
                    copy.write_row(row)
        result = conn.execute(text(INSERT_SQL))
        return int(result.rowcount or 0)


def log_alert(event: dict[str, Any]) -> None:
    log.error("ALERT %s", json.dumps(event, ensure_ascii=False))


def make_webhook_alert(url: str) -> Callable[[dict[str, Any]], None]:
    def _send(event: dict[str, Any]) -> None:
        body = json.dumps(event, ensure_ascii=False).encode("utf-8")
        request = urllib.request.Request(
            url, data=body, headers={"Content-Type": "application/json"}
        )
        try:
            with urllib.request.urlopen(request, timeout=3) as response:  # noqa: S310
                response.read()
        except Exception as exc:  # pragma: no cover - 告警通道失败只记日志
            log.error("告警 webhook 发送失败：%s", exc)

    return _send


class Worker:
    def __init__(
        self,
        engine: Engine,
        queue: Queue,
        *,
        max_attempts: int = 3,
        backoff_seconds: float = 0.05,
        batch_size: int = 20,
        consumer: str = "worker-1",
        alert_sink: Callable[[dict[str, Any]], None] | None = None,
        writer: Callable[[Engine, dict[str, Any]], int] | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.engine = engine
        self.queue = queue
        self.max_attempts = max(1, max_attempts)
        self.backoff_seconds = max(0.0, backoff_seconds)
        self.batch_size = batch_size
        self.consumer = consumer
        self.alert_sink = alert_sink or log_alert
        self.writer = writer or write_batch
        self.sleep = sleep

    def _alert(self, payload: dict[str, Any]) -> None:
        try:
            self.alert_sink(payload)
        except Exception as exc:  # pragma: no cover - 告警失败不影响消费
            log.error("告警回调失败：%s", exc)

    def _handle(self, message_id: str, message: dict[str, Any], stats: WorkerStats) -> None:
        last_error = ""
        for attempt in range(1, self.max_attempts + 1):
            try:
                written = self.writer(self.engine, message)
                self.queue.ack(message_id)
                stats.messages += 1
                stats.written += written
                return
            except Exception as exc:  # noqa: BLE001 - 入库失败要重试并告警
                last_error = f"{type(exc).__name__}: {exc}"
                stats.failed_attempts += 1
                log.warning(
                    "批次入库失败 batch=%s attempt=%s/%s err=%s",
                    message.get("batch_id"),
                    attempt,
                    self.max_attempts,
                    last_error,
                )
                if attempt < self.max_attempts:
                    self.sleep(self.backoff_seconds * (2 ** (attempt - 1)))
                    continue
                self.queue.dead_letter(message, last_error)
                self.queue.ack(message_id)
                stats.dead_lettered += 1
                self._alert(
                    {
                        "type": "track_worker_dead_letter",
                        "level": "error",
                        "batch_id": message.get("batch_id"),
                        "org_id": message.get("org_id"),
                        "events": len(message.get("events") or []),
                        "attempts": attempt,
                        "error": last_error,
                        "at": datetime.now(timezone.utc).isoformat(),
                    }
                )

    def process_once(
        self, count: int | None = None, block_ms: int = 0, reclaim_idle_ms: int | None = None
    ) -> WorkerStats:
        stats = WorkerStats()
        if reclaim_idle_ms is not None:
            # 崩溃恢复：接管本组超时未 ACK 的消息，与航班消息一样处理
            for message_id, message in self.queue.reclaim(
                self.consumer, reclaim_idle_ms, count or self.batch_size
            ):
                self._handle(message_id, message, stats)
        batch = self.queue.read_batch(self.consumer, count or self.batch_size, block_ms)
        for message_id, message in batch:
            self._handle(message_id, message, stats)
        return stats

    def drain_until_empty(self, max_rounds: int = 100) -> WorkerStats:
        total = WorkerStats()
        for _ in range(max_rounds):
            stats = self.process_once()
            total.messages += stats.messages
            total.written += stats.written
            total.failed_attempts += stats.failed_attempts
            total.dead_lettered += stats.dead_lettered
            if stats.messages == 0 and stats.dead_lettered == 0:
                break
        return total

    def run_forever(self, idle_sleep_seconds: float = 0.5) -> None:
        stopped = {"flag": False}

        def _stop(signum: int, frame: Any) -> None:  # pragma: no cover - 信号路径
            stopped["flag"] = True

        if hasattr(signal, "SIGTERM"):
            signal.signal(signal.SIGTERM, _stop)
        if hasattr(signal, "SIGINT"):
            signal.signal(signal.SIGINT, _stop)
        log.info("worker 启动 consumer=%s stream=%s", self.consumer, getattr(self.queue, "stream_key", "?"))
        while not stopped["flag"]:
            try:
                self.process_once(block_ms=2000)
            except QueueUnavailable as exc:  # pragma: no cover - 运行期重连
                log.error("队列不可用，稍后重试：%s", exc)
                self.sleep(2)
                continue
            self.sleep(idle_sleep_seconds)


def main() -> int:  # pragma: no cover - 命令行入口
    from app.config import Settings
    from app.db import make_engine
    from app.queue import get_queue

    logging.basicConfig(
        level=os.environ.get("TRACK_LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = Settings.from_env()
    engine = make_engine(settings.database_url)
    queue = get_queue(settings)
    alert: Callable[[dict[str, Any]], None] = (
        make_webhook_alert(settings.alert_webhook) if settings.alert_webhook else log_alert
    )
    worker = Worker(
        engine,
        queue,
        max_attempts=settings.worker_max_attempts,
        backoff_seconds=settings.worker_retry_backoff_seconds,
        batch_size=settings.worker_batch_size,
        consumer=os.environ.get("TRACK_CONSUMER_NAME", "worker-1"),
        alert_sink=alert,
    )
    try:
        worker.run_forever()
    finally:
        queue.close()
        engine.dispose()
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
