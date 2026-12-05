"""AC4：worker 集成测试——事件最终写入 track_event。

真实链路：HTTP 202 → Redis Stream → XREADGROUP → COPY → track_event。
另外覆盖重试、死信+告警、崩溃接管（reclaim）与唯一键去重。
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

from app.ingest import hash_ip
from app.worker import Worker, write_batch
from tests.helpers import (
    IP_SALT,
    auth,
    batch,
    event,
    row_count,
    rows,
    token_for,
)


def _headers():
    return auth(token_for(uuid.uuid4(), uuid.uuid4()))


def test_worker_writes_events_into_track_event(redis_client, engine):
    payload = batch([event(0, name="demo_login"), event(1, name="demo_view")])
    response = redis_client.post("/api/track/batch", json=payload, headers=_headers())
    assert response.status_code == 202

    worker = Worker(engine, redis_client.app.state.queue, consumer="ac4-worker")
    stats = worker.process_once()
    assert stats.messages == 1
    assert stats.written == 2

    stored = rows(engine)
    assert [row["event_name"] for row in stored] == ["demo_login", "demo_view"]
    assert row_count(engine) == 2
    assert redis_client.app.state.queue.pending_count() == 0


def test_worker_persists_received_at_and_ip_hash(redis_client, engine):
    before = datetime.now(timezone.utc)
    redis_client.post("/api/track/batch", json=batch([event(0)]), headers=_headers())
    Worker(engine, redis_client.app.state.queue, consumer="ac4-meta").process_once()
    after = datetime.now(timezone.utc)

    row = rows(engine)[0]
    received_at = row["received_at"]
    assert before - timedelta(seconds=1) <= received_at <= after + timedelta(seconds=1)
    assert row["ip_hash"] == hash_ip(IP_SALT, "testclient")
    assert len(row["ip_hash"]) == 64
    assert row["ip_hash"] != "testclient"
    assert row["ts_corrected"] is False


def test_worker_corrects_client_ts_older_than_24h(redis_client, engine):
    old_ts = int((datetime.now(timezone.utc) - timedelta(days=3)).timestamp() * 1000)
    redis_client.post(
        "/api/track/batch", json=batch([event(0, ts=old_ts)]), headers=_headers()
    )
    Worker(engine, redis_client.app.state.queue, consumer="ac4-ts").process_once()

    row = rows(engine)[0]
    assert row["ts_corrected"] is True
    assert row["client_ts"] == row["received_at"]


def test_redelivery_is_idempotent_on_event_id(redis_client, engine):
    fixed_id = "evt-fixed-dedupe-1"
    headers = _headers()  # 同一 org 才会命中 (org_id, event_id) 唯一键
    for _ in range(2):
        payload = batch([event(0, event_id=fixed_id)])
        assert redis_client.post("/api/track/batch", json=payload, headers=headers).status_code == 202

    worker = Worker(engine, redis_client.app.state.queue, consumer="ac4-dedupe")
    stats = worker.drain_until_empty()
    assert stats.messages == 2
    assert stats.written == 1
    assert row_count(engine) == 1


def test_worker_retries_transient_failure_then_succeeds(client, engine):
    client.post("/api/track/batch", json=batch([event(0)]), headers=_headers())
    queue = client.app.state.queue
    calls = {"n": 0}

    def flaky(eng, message):
        calls["n"] += 1
        if calls["n"] < 3:
            raise RuntimeError("simulated COPY failure")
        return write_batch(eng, message)

    worker = Worker(
        engine, queue, max_attempts=3, writer=flaky, sleep=lambda _: None
    )
    stats = worker.process_once()
    assert calls["n"] == 3
    assert stats.failed_attempts == 2
    assert stats.written == 1
    assert row_count(engine) == 1
    assert queue.pending_count() == 0


def test_worker_dead_letters_and_alerts_after_max_attempts(client, engine):
    client.post("/api/track/batch", json=batch([event(0)]), headers=_headers())
    queue = client.app.state.queue
    alerts: list[dict] = []

    def always_fail(eng, message):
        raise RuntimeError("database unavailable")

    worker = Worker(
        engine,
        queue,
        max_attempts=2,
        writer=always_fail,
        alert_sink=alerts.append,
        sleep=lambda _: None,
    )
    stats = worker.process_once()
    assert stats.dead_lettered == 1
    assert stats.failed_attempts == 2
    dead = queue.dead_letters
    assert len(dead) == 1
    assert "database unavailable" in dead[0][0]
    assert alerts and alerts[0]["type"] == "track_worker_dead_letter"
    assert alerts[0]["attempts"] == 2
    # 坏消息已 ACK，不会把消费组卡住
    assert queue.pending_count() == 0


def test_worker_reclaims_pending_message_from_crashed_consumer(client, engine):
    client.post("/api/track/batch", json=batch([event(0)]), headers=_headers())
    queue = client.app.state.queue
    crashed = queue.read_batch("crashed-consumer", 10)
    assert len(crashed) == 1
    assert queue.pending_count() == 1

    worker = Worker(engine, queue, consumer="recovery-consumer", sleep=lambda _: None)
    stats = worker.process_once(reclaim_idle_ms=0)
    assert stats.written == 1
    assert row_count(engine) == 1
    assert queue.pending_count() == 0


def test_worker_copies_a_full_batch_of_50_events(client, engine):
    client.post("/api/track/batch", json=batch([event(i) for i in range(50)]), headers=_headers())
    worker = Worker(engine, client.app.state.queue, consumer="ac4-bulk")
    stats = worker.drain_until_empty()
    assert stats.written == 50
    assert row_count(engine) == 50
