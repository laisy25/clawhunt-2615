"""AC2：请求中伪造的 contact_id 被忽略，入库值来自 token。

断言分两层：
1) 入队消息里的 contact_id 来自 token；
2) worker 落库后 track_event.contact_id 也是 token 的值，伪造值没有出现在任何行。
"""

from __future__ import annotations

import uuid

from app.worker import Worker
from tests.helpers import (
    auth,
    batch,
    event,
    expired_token,
    row_count,
    rows,
    tamper,
    token_for,
)


def _run_worker(engine, client) -> None:
    worker = Worker(engine, client.app.state.queue, consumer="t-ac2")
    stats = worker.process_once()
    assert stats.messages == 1


def test_forged_contact_id_is_ignored_in_favor_of_token(client, engine):
    real_contact = uuid.uuid4()
    forged_contact = uuid.uuid4()
    org_id = uuid.uuid4()
    token = token_for(real_contact, org_id)
    payload = batch(
        [
            event(0, contact_id=str(forged_contact)),
            event(1, contact_id=str(forged_contact)),
        ]
    )
    response = client.post("/api/track/batch", json=payload, headers=auth(token))
    assert response.status_code == 202
    assert response.json()["accepted"] == 2

    queued = client.app.state.queue.peek(10)
    assert len(queued) == 1
    message = queued[0]
    assert message["contact_id"] == str(real_contact)
    assert str(forged_contact) not in str(message)

    _run_worker(engine, client)
    stored = rows(engine)
    assert len(stored) == 2
    assert {str(row["contact_id"]) for row in stored} == {str(real_contact)}
    assert {str(row["org_id"]) for row in stored} == {str(org_id)}


def test_top_level_forged_contact_id_is_ignored(client, engine):
    real_contact = uuid.uuid4()
    forged = uuid.uuid4()
    payload = batch([event(0)], contact_id=str(forged))
    response = client.post(
        "/api/track/batch", json=payload, headers=auth(token_for(real_contact, uuid.uuid4()))
    )
    assert response.status_code == 202
    _run_worker(engine, client)
    assert str(rows(engine)[0]["contact_id"]) == str(real_contact)


def test_anon_request_requires_uuid_v4(client, engine):
    anon_id = str(uuid.uuid4())
    response = client.post("/api/track/batch", json=batch([event(0)], anon_id=anon_id))
    assert response.status_code == 202
    _run_worker(engine, client)
    stored = rows(engine)[0]
    assert stored["contact_id"] is None
    assert str(stored["anon_id"]) == anon_id


def test_event_level_anon_id_is_accepted_without_token(client, engine):
    anon_id = str(uuid.uuid4())
    response = client.post("/api/track/batch", json=batch([event(0, anon_id=anon_id)]))
    assert response.status_code == 202
    _run_worker(engine, client)
    assert str(rows(engine)[0]["anon_id"]) == anon_id


def test_invalid_anon_id_is_rejected(client):
    not_v4 = str(uuid.uuid1())
    response = client.post("/api/track/batch", json=batch([event(0)], anon_id=not_v4))
    assert response.status_code == 422
    assert response.json()["code"] == "invalid_anon_id"


def test_missing_identity_is_rejected(client):
    response = client.post("/api/track/batch", json=batch([event(0)]))
    assert response.status_code == 422
    assert response.json()["code"] == "identity_required"


def test_tampered_token_is_rejected(client):
    token = token_for(uuid.uuid4(), uuid.uuid4())
    response = client.post(
        "/api/track/batch", json=batch([event(0)]), headers=auth(tamper(token))
    )
    assert response.status_code == 401
    assert response.json()["code"] == "invalid_token"
    assert row_count(client.app.state.engine) == 0


def test_expired_token_is_rejected(client):
    response = client.post(
        "/api/track/batch",
        json=batch([event(0)]),
        headers=auth(expired_token(uuid.uuid4(), uuid.uuid4())),
    )
    assert response.status_code == 401
    assert response.json()["code"] == "token_expired"
