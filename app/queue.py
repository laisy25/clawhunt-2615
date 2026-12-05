"""异步队列：Redis Stream 为生产实现，内存实现只用于本地/单测。

消息体是一条采集批次（已归一化的事件数组），一次 XADD 对应一次请求，
worker 以消费组（consumer group）读取，成功入库后 XACK；失败重试，
超过上限写死信流并告警。

Redis 5.0 即可用（XADD/XREADGROUP/XACK/XPENDING/XCLAIM 都是 5.0 能力），
不依赖 Redis 6.2 的 XAUTOCLAIM。
"""

from __future__ import annotations

import json
import uuid
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Protocol

import redis as redis_lib

from app.config import Settings


class QueueUnavailable(RuntimeError):
    """队列不可用：采集接口必须失败返回，不能假装 202。"""


class Queue(Protocol):
    def publish(self, payload: dict[str, Any]) -> str: ...

    def read_batch(
        self, consumer: str, count: int, block_ms: int = 0
    ) -> list[tuple[str, dict[str, Any]]]: ...

    def ack(self, *message_ids: str) -> int: ...

    def reclaim(
        self, consumer: str, min_idle_ms: int, count: int
    ) -> list[tuple[str, dict[str, Any]]]: ...

    def dead_letter(self, payload: dict[str, Any], reason: str) -> str: ...

    def pending_count(self) -> int: ...

    def close(self) -> None: ...


def _dumps(payload: dict[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


class RedisStreamQueue:
    def __init__(
        self,
        url: str,
        stream_key: str,
        group: str,
        dead_letter_key: str,
        *,
        client: Any | None = None,
    ) -> None:
        self.stream_key = stream_key
        self.group = group
        self.dead_letter_key = dead_letter_key
        self._client = client or redis_lib.Redis.from_url(
            url,
            decode_responses=True,
            protocol=2,  # Redis 5 不支持 RESP3 的 HELLO，显式用 RESP2
            socket_connect_timeout=2,
            socket_timeout=5,
        )
        try:
            self._client.ping()
        except redis_lib.RedisError as exc:  # pragma: no cover - 部署期错误
            raise QueueUnavailable(f"Redis 不可用（{url}）：{exc}") from exc
        try:
            self._client.xgroup_create(stream_key, group, id="0", mkstream=True)
        except redis_lib.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    def publish(self, payload: dict[str, Any]) -> str:
        try:
            return str(self._client.xadd(self.stream_key, {"payload": _dumps(payload)}))
        except redis_lib.RedisError as exc:
            raise QueueUnavailable(f"写入采集队列失败：{exc}") from exc

    def read_batch(
        self, consumer: str, count: int, block_ms: int = 0
    ) -> list[tuple[str, dict[str, Any]]]:
        try:
            rows = self._client.xreadgroup(
                self.group,
                consumer,
                {self.stream_key: ">"},
                count=count,
                block=block_ms or None,
            )
        except redis_lib.RedisError as exc:
            raise QueueUnavailable(f"读取采集队列失败：{exc}") from exc
        return self._parse(rows)

    @staticmethod
    def _parse(rows: Any) -> list[tuple[str, dict[str, Any]]]:
        parsed: list[tuple[str, dict[str, Any]]] = []
        for _stream, messages in rows or []:
            for message_id, fields in messages:
                if fields and "payload" in fields:
                    parsed.append((str(message_id), json.loads(fields["payload"])))
        return parsed

    def reclaim(
        self, consumer: str, min_idle_ms: int, count: int
    ) -> list[tuple[str, dict[str, Any]]]:
        """接管崩溃消费者遗留的 pending 消息（Redis 5 用 XPENDING+XCLAIM）。"""
        try:
            summary = self._client.xpending(self.stream_key, self.group)
        except redis_lib.RedisError as exc:
            raise QueueUnavailable(f"读取 pending 失败：{exc}") from exc
        if not summary or not summary.get("pending"):
            return []
        ids = [
            item["message_id"]
            for item in self._client.xpending_range(
                self.stream_key, self.group, "-", "+", count
            )
        ]
        if not ids:
            return []
        claimed = self._client.xclaim(
            self.stream_key, self.group, consumer, min_idle_ms, ids
        )
        return [
            (str(message_id), json.loads(fields["payload"]))
            for message_id, fields in claimed
            if fields and "payload" in fields
        ]

    def ack(self, *message_ids: str) -> int:
        if not message_ids:
            return 0
        return int(self._client.xack(self.stream_key, self.group, *message_ids))

    def dead_letter(self, payload: dict[str, Any], reason: str) -> str:
        return str(
            self._client.xadd(
                self.dead_letter_key,
                {
                    "payload": _dumps(payload),
                    "reason": reason,
                    "failed_at": datetime.now(timezone.utc).isoformat(),
                },
            )
        )

    def pending_count(self) -> int:
        summary = self._client.xpending(self.stream_key, self.group)
        return int(summary.get("pending", 0)) if summary else 0

    def close(self) -> None:
        try:
            self._client.close()
        except Exception:  # pragma: no cover - 关闭失败不影响退出
            pass


@dataclass
class _MemoryMessage:
    message_id: str
    payload: dict[str, Any]


class MemoryQueue:
    """进程内队列：只用于单测与无 Redis 的本地演示。

    语义与 Redis 实现一致（publish / read / ack / reclaim / dead），
    但进程退出即丢，README 明确标注不可用于生产。
    """

    def __init__(self) -> None:
        self._pending: deque[_MemoryMessage] = deque()
        self._inflight: dict[str, _MemoryMessage] = {}
        self._ack: set[str] = set()
        self._delivered_at: dict[str, float] = {}
        self._dead: list[tuple[str, dict[str, Any]]] = []
        self._seq = 0

    def publish(self, payload: dict[str, Any]) -> str:
        self._seq += 1
        message_id = f"mem-{self._seq}-{uuid.uuid4().hex[:8]}"
        self._pending.append(_MemoryMessage(message_id, payload))
        return message_id

    def read_batch(
        self, consumer: str, count: int, block_ms: int = 0
    ) -> list[tuple[str, dict[str, Any]]]:
        out: list[tuple[str, dict[str, Any]]] = []
        while self._pending and len(out) < count:
            msg = self._pending.popleft()
            self._inflight[msg.message_id] = msg
            self._delivered_at[msg.message_id] = datetime.now(timezone.utc).timestamp()
            out.append((msg.message_id, msg.payload))
        return out

    def reclaim(
        self, consumer: str, min_idle_ms: int, count: int
    ) -> list[tuple[str, dict[str, Any]]]:
        now = datetime.now(timezone.utc).timestamp()
        out: list[tuple[str, dict[str, Any]]] = []
        for message_id, msg in list(self._inflight.items()):
            idle_ms = (now - self._delivered_at.get(message_id, now)) * 1000
            if idle_ms >= min_idle_ms and len(out) < count:
                out.append((message_id, msg.payload))
        return out

    def ack(self, *message_ids: str) -> int:
        count = 0
        for message_id in message_ids:
            if message_id in self._inflight:
                del self._inflight[message_id]
                self._delivered_at.pop(message_id, None)
                self._ack.add(message_id)
                count += 1
        return count

    def dead_letter(self, payload: dict[str, Any], reason: str) -> str:
        message_id = f"dead-{len(self._dead) + 1}"
        self._dead.append((reason, payload))
        return message_id

    @property
    def dead_letters(self) -> list[tuple[str, dict[str, Any]]]:
        return list(self._dead)

    def pending_count(self) -> int:
        return len(self._inflight)

    def peek(self, count: int = 10) -> list[dict[str, Any]]:
        """只读查看尚未投递的消息（测试/排障用，不改变队列状态）。"""
        return [msg.payload for msg in list(self._pending)[:count]]

    def close(self) -> None:
        return None


def get_queue(settings: Settings, *, client: Any | None = None) -> Queue:
    """按配置返回队列；未配置 Redis 时退回内存实现（仅本地/测试）。"""
    if not settings.redis_url:
        return MemoryQueue()
    return RedisStreamQueue(
        settings.redis_url,
        settings.stream_key,
        settings.consumer_group,
        settings.dead_letter_key,
        client=client,
    )
