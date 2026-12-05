"""协议边界：gzip、内容类型、ts 归一化、ip_hash、健康检查。

这些不在四条验收的标题里，但都是验收标准能成立的前提：
没有 gzip 解压就谈不上「支持 gzip」；没有 ts/ip_hash 规则，AC4 的入库值就不对。
"""

from __future__ import annotations

import gzip
import json
import uuid
from datetime import datetime, timedelta, timezone

from app.ingest import hash_ip
from tests.helpers import IP_SALT, auth, batch, event, token_for


def _headers():
    return auth(token_for(uuid.uuid4(), uuid.uuid4()))


def test_gzip_body_is_accepted(client):
    body = gzip.compress(json.dumps(batch([event(0), event(1)])).encode("utf-8"))
    response = client.post(
        "/api/track/batch",
        content=body,
        headers={"Content-Type": "application/json", "Content-Encoding": "gzip", **_headers()},
    )
    assert response.status_code == 202
    assert response.json()["accepted"] == 2
    assert len(client.app.state.queue.peek()[0]["events"]) == 2


def test_invalid_gzip_body_is_rejected(client):
    response = client.post(
        "/api/track/batch",
        content=b"not really gzip",
        headers={"Content-Type": "application/json", "Content-Encoding": "gzip", **_headers()},
    )
    assert response.status_code == 400
    assert response.json()["code"] == "invalid_gzip_body"


def test_unsupported_content_encoding_is_rejected(client):
    response = client.post(
        "/api/track/batch",
        content=json.dumps(batch([event(0)])).encode(),
        headers={"Content-Type": "application/json", "Content-Encoding": "br", **_headers()},
    )
    assert response.status_code == 415
    assert response.json()["code"] == "unsupported_content_encoding"


def test_non_json_content_type_is_rejected(client):
    response = client.post(
        "/api/track/batch",
        content="hello",
        headers={"Content-Type": "text/plain", **_headers()},
    )
    assert response.status_code == 415
    assert response.json()["code"] == "unsupported_media_type"


def test_invalid_json_is_rejected(client):
    response = client.post(
        "/api/track/batch",
        content=b"{not json",
        headers={"Content-Type": "application/json", **_headers()},
    )
    assert response.status_code == 400
    assert response.json()["code"] == "invalid_json"


def test_missing_required_fields_is_rejected(client):
    response = client.post(
        "/api/track/batch",
        json={"events": [event(0)]},
        headers=_headers(),
    )
    assert response.status_code == 422
    assert response.json()["code"] == "invalid_batch"


def test_empty_events_returns_202_with_zero_counts(client):
    response = client.post("/api/track/batch", json=batch([]), headers=_headers())
    assert response.status_code == 202
    assert response.json() == {
        "batch_id": response.json()["batch_id"],
        "accepted": 0,
        "rejected": 0,
        "received_at": response.json()["received_at"],
    }
    assert client.app.state.queue.peek() == []


def test_numeric_ts_in_seconds_is_accepted(client):
    expected = datetime.now(timezone.utc).replace(microsecond=0)
    response = client.post(
        "/api/track/batch",
        json=batch([event(0, ts=int(expected.timestamp()))]),
        headers=_headers(),
    )
    assert response.status_code == 202
    queued_ts = datetime.fromisoformat(client.app.state.queue.peek()[0]["events"][0]["client_ts"])
    assert abs((queued_ts - expected).total_seconds()) <= 2
    assert client.app.state.queue.peek()[0]["events"][0]["ts_corrected"] is False


def test_future_ts_beyond_24h_is_corrected(client):
    future = int((datetime.now(timezone.utc) + timedelta(days=2)).timestamp() * 1000)
    response = client.post(
        "/api/track/batch", json=batch([event(0, ts=future)]), headers=_headers()
    )
    assert response.status_code == 202
    queued = client.app.state.queue.peek()[0]["events"][0]
    assert queued["ts_corrected"] is True
    assert queued["client_ts"] == client.app.state.queue.peek()[0]["received_at"]


def test_ip_hash_is_salted_sha256(client):
    response = client.post("/api/track/batch", json=batch([event(0)]), headers=_headers())
    assert response.status_code == 202
    queued = client.app.state.queue.peek()[0]
    assert queued["ip_hash"] == hash_ip(IP_SALT, "testclient")


def test_healthz_reports_queue_backend(client):
    response = client.get("/healthz")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"
    assert response.json()["queue"] == "MemoryQueue"
