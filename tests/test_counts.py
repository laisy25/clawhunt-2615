"""AC3：接口返回 202 及正确的 accepted 与 rejected 计数。

规则：整批不合规（条数/体积/身份/JSON）走 4xx；单条事件不合规只计入 rejected，
整批仍然 202 且合法事件照常入库——埋点 SDK 不能因为一条脏数据丢掉整屏。
"""

from __future__ import annotations

import uuid
from datetime import datetime

from tests.helpers import auth, batch, event, token_for


def _headers():
    return auth(token_for(uuid.uuid4(), uuid.uuid4()))


def test_202_with_mixed_accepted_and_rejected(client):
    payload = batch(
        [
            event(0),
            event(1),
            event(2, ts="not-a-timestamp"),  # 时间不可解析 → rejected
            {"ts": int(datetime.now().timestamp() * 1000), "props": {}},  # 缺 event_name → rejected
        ]
    )
    response = client.post("/api/track/batch", json=payload, headers=_headers())
    assert response.status_code == 202
    body = response.json()
    assert body["accepted"] == 2
    assert body["rejected"] == 2
    assert body["batch_id"]
    assert body["received_at"]


def test_202_all_valid_events(client):
    response = client.post(
        "/api/track/batch", json=batch([event(i) for i in range(3)]), headers=_headers()
    )
    assert response.status_code == 202
    assert response.json()["accepted"] == 3
    assert response.json()["rejected"] == 0


def test_202_all_invalid_events_still_returns_202(client):
    payload = batch([{"props": {}}, {"event_name": "", "ts": 0}])
    response = client.post("/api/track/batch", json=payload, headers=_headers())
    assert response.status_code == 202
    assert response.json()["accepted"] == 0
    assert response.json()["rejected"] == 2
    assert client.app.state.queue.peek() == []


def test_accepted_events_are_enqueued_with_counts(client):
    payload = batch([event(0), event(1), event(2, ts="bad")])
    response = client.post("/api/track/batch", json=payload, headers=_headers())
    body = response.json()
    queued = client.app.state.queue.peek()
    assert len(queued) == 1
    assert len(queued[0]["events"]) == body["accepted"] == 2
    assert len(payload["events"]) - body["accepted"] == body["rejected"] == 1


def test_response_contains_request_id_header(client):
    response = client.post(
        "/api/track/batch",
        json=batch([event(0)]),
        headers={**_headers(), "X-Request-Id": "demo-request-1"},
    )
    assert response.status_code == 202
    assert response.headers["X-Request-Id"] == "demo-request-1"
