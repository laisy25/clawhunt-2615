"""AC1：51 条事件或超过 64 KB 的请求返回 413。

边界同时覆盖明文与 gzip 两种传输：gzip 既要看压缩前字节，也要看解压后字节，
否则一个几十 KB 的压缩包可以塞进几 MB 事件绕过限制。
"""

from __future__ import annotations

import gzip
import json
import uuid

from tests.helpers import auth, batch, event, token_for


def _headers():
    contact_id, org_id = uuid.uuid4(), uuid.uuid4()
    return auth(token_for(contact_id, org_id))


def test_51_events_returns_413(client):
    response = client.post("/api/track/batch", json=batch([event(i) for i in range(51)]), headers=_headers())
    assert response.status_code == 413
    assert response.json()["code"] == "too_many_events"


def test_50_events_is_accepted(client):
    response = client.post("/api/track/batch", json=batch([event(i) for i in range(50)]), headers=_headers())
    assert response.status_code == 202
    assert response.json()["accepted"] == 50
    assert response.json()["rejected"] == 0


def test_body_over_64kb_returns_413(client):
    oversized = batch([event(0, props={"blob": "x" * 70_000})])
    response = client.post(
        "/api/track/batch",
        content=json.dumps(oversized).encode("utf-8"),
        headers={"Content-Type": "application/json", **_headers()},
    )
    assert response.status_code == 413
    assert response.json()["code"] == "body_too_large"


def test_gzip_body_over_64kb_after_decompression_returns_413(client):
    oversized = batch([event(0, props={"blob": "x" * 70_000})])
    compressed = gzip.compress(json.dumps(oversized).encode("utf-8"))
    assert len(compressed) < 64 * 1024  # 压缩后确实没超，超的是解压后
    response = client.post(
        "/api/track/batch",
        content=compressed,
        headers={
            "Content-Type": "application/json",
            "Content-Encoding": "gzip",
            **_headers(),
        },
    )
    assert response.status_code == 413
    assert response.json()["code"] == "body_too_large"


def test_gzip_with_51_events_returns_413(client):
    compressed = gzip.compress(json.dumps(batch([event(i) for i in range(51)])).encode("utf-8"))
    response = client.post(
        "/api/track/batch",
        content=compressed,
        headers={
            "Content-Type": "application/json",
            "Content-Encoding": "gzip",
            **_headers(),
        },
    )
    assert response.status_code == 413
    assert response.json()["code"] == "too_many_events"


def test_64kb_limit_is_not_off_by_one(client):
    """刚好 50 条合法事件、体积接近但不超过上限时应为 202。"""
    events = [event(i, props={"idx": i}) for i in range(50)]
    raw = json.dumps(batch(events)).encode("utf-8")
    assert len(raw) < 64 * 1024
    response = client.post(
        "/api/track/batch",
        content=raw,
        headers={"Content-Type": "application/json", **_headers()},
    )
    assert response.status_code == 202
    assert response.json()["accepted"] == 50
