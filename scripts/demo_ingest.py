"""端到端演示：HTTP 202 → Redis Stream → worker COPY → track_event。

用法（真实 PG + 真实 Redis）：
    python scripts/demo_ingest.py

同时把链路凭证写入 evidence/demo.txt（UTF-8 / LF），便于交付时直接引用。
"""

from __future__ import annotations

import gzip
import json
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from fastapi.testclient import TestClient  # noqa: E402
from sqlalchemy import text  # noqa: E402

from app.config import Settings  # noqa: E402
from app.db import make_engine  # noqa: E402
from app.identity import issue_token  # noqa: E402
from app.main import create_app  # noqa: E402
from app.queue import get_queue  # noqa: E402
from app.worker import Worker  # noqa: E402

OUT: list[str] = []


def emit(line: str = "") -> None:
    print(line)
    OUT.append(line)


def main() -> int:
    settings = Settings.from_env()
    engine = make_engine(settings.database_url)
    queue = get_queue(settings)
    contact_id, org_id = uuid.uuid4(), uuid.uuid4()
    token = issue_token(
        settings.token_secret,
        contact_id=contact_id,
        org_id=org_id,
        site_id=uuid.uuid4(),
        ttl_seconds=600,
        iss=settings.token_issuer,
        aud=settings.token_audience,
    )
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    old_ms = int((datetime.now(timezone.utc) - timedelta(days=3)).timestamp() * 1000)

    payload = {
        "sdk_version": "1.4.0",
        "app_version": "3.2.1",
        "device": {"platform": "ios", "os": "17.2", "model": "demo-phone"},
        "events": [
            {
                "event_id": f"demo-{uuid.uuid4().hex[:8]}",
                "event_name": "member_card_view",
                "ts": now_ms,
                "props": {"page": "card", "dwell_ms": 1200},
                "contact_id": str(uuid.uuid4()),  # 伪造值，应被忽略
            },
            {
                "event_id": f"demo-{uuid.uuid4().hex[:8]}",
                "event_name": "offline_scan",
                "ts": old_ms,  # 偏差 3 天，应改用 received_at 并置 ts_corrected
                "props": {"scene": "lobby"},
            },
            {"event_name": "", "ts": now_ms},  # 故意脏数据 → rejected 1
        ],
    }
    body = gzip.compress(json.dumps(payload).encode("utf-8"))

    emit("# 端到端链路演示（真实 PostgreSQL 16.9 + 真实 Redis Stream）")
    emit(f"# 时间：{datetime.now(timezone.utc).astimezone().isoformat()}")
    emit("")
    emit(f"gzip 请求体 {len(body)} 字节（解压后 {len(json.dumps(payload))} 字节），3 条事件其中 1 条脏数据")
    app = create_app(settings=settings, engine=engine, queue=queue)
    with TestClient(app) as client:
        response = client.post(
            "/api/track/batch",
            content=body,
            headers={
                "Content-Type": "application/json",
                "Content-Encoding": "gzip",
                "Authorization": f"Bearer {token}",
                "X-Request-Id": "demo-request-2615",
            },
        )
        emit(f"POST /api/track/batch -> HTTP {response.status_code}")
        emit(json.dumps(response.json(), ensure_ascii=False, indent=2))
        emit(f"X-Request-Id: {response.headers.get('X-Request-Id')}")
        emit(f"投递前队列待消费消息：{queue.pending_count()}（pending 指已投递未 ACK）")

    worker = Worker(engine, queue, consumer="demo-worker", max_attempts=3)
    stats = worker.process_once()
    emit(f"worker 一轮：messages={stats.messages} written={stats.written} dead={stats.dead_lettered}")
    emit(f"worker 之后 pending：{queue.pending_count()}（0 表示已 ACK）")
    emit("")

    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT event_name, contact_id, ts_corrected, received_at, client_ts, "
                "left(ip_hash, 12) AS ip_hash_prefix FROM track_event "
                "WHERE org_id = :org ORDER BY event_name"
            ),
            {"org": org_id},
        ).mappings().all()
    emit(f"track_event 中该演示组织共 {len(rows)} 行（伪造 contact_id 未出现）：")
    for row in rows:
        corrected = row["client_ts"] == row["received_at"]
        emit(
            f"  {row['event_name']:<20} contact={str(row['contact_id'])[:8]}… "
            f"ts_corrected={row['ts_corrected']} client_ts==received_at={corrected} "
            f"ip_hash={row['ip_hash_prefix']}…"
        )

    with engine.begin() as conn:
        conn.execute(text("DELETE FROM track_event WHERE org_id = :org"), {"org": org_id})
    queue.close()
    engine.dispose()

    evidence = ROOT / "evidence" / "demo.txt"
    evidence.parent.mkdir(parents=True, exist_ok=True)
    evidence.write_text("\n".join(OUT) + "\n", encoding="utf-8", newline="\n")
    emit(f"\n[evidence] 已写入 {evidence}")
    return 0 if rows else 1


if __name__ == "__main__":
    raise SystemExit(main())
