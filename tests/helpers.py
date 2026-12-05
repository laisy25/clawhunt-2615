"""测试辅助：造 token、造事件、读库。

只用虚构数据：contact_id / org_id 都是随机 UUID，事件名是 demo_*，
请求体里的 props 不含任何真实个人信息。
"""

from __future__ import annotations

import base64
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import text

TOKEN_SECRET = "track-2615-test-secret-32-bytes-min"
IP_SALT = "track-2615-test-salt"
SECRET = TOKEN_SECRET


def token_for(
    contact_id: uuid.UUID,
    org_id: uuid.UUID,
    site_id: uuid.UUID | None = None,
    *,
    ttl_seconds: int = 3600,
    secret: str = TOKEN_SECRET,
) -> str:
    from app.identity import issue_token

    return issue_token(
        secret,
        contact_id=contact_id,
        org_id=org_id,
        site_id=site_id,
        ttl_seconds=ttl_seconds,
    )


def expired_token(contact_id: uuid.UUID, org_id: uuid.UUID) -> str:
    from app.identity import issue_token

    past = datetime.now(timezone.utc) - timedelta(hours=2)
    return issue_token(
        TOKEN_SECRET,
        contact_id=contact_id,
        org_id=org_id,
        ttl_seconds=60,
        now=past,
    )


def tamper(token: str) -> str:
    head, payload, sig = token.split(".")
    flipped = ("A" if sig[0] != "A" else "B") + sig[1:]
    return f"{head}.{payload}.{flipped}"


def event(
    index: int = 0,
    *,
    ts: object | None = None,
    name: str | None = None,
    props: dict | None = None,
    **extra: object,
) -> dict:
    payload = {
        "event_id": f"evt-{uuid.uuid4().hex[:12]}",
        "event_name": name or f"demo_event_{index}",
        "ts": int(datetime.now(timezone.utc).timestamp() * 1000) if ts is None else ts,
        "props": props if props is not None else {"page": "home", "idx": index},
    }
    payload.update(extra)
    return payload


def batch(events: list[dict], *, sdk: str = "1.2.3", app: str = "2.0.0", **extra) -> dict:
    payload = {
        "sdk_version": sdk,
        "app_version": app,
        "device": {"platform": "ios", "model": "demo-device", "os": "17.0"},
        "events": events,
    }
    payload.update(extra)
    return payload


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def iso_now() -> datetime:
    return datetime.now(timezone.utc)


def rows(engine) -> list[dict]:
    with engine.connect() as conn:
        result = conn.execute(
            text(
                "SELECT id, org_id, site_id, event_id, event_name, contact_id, anon_id, "
                "sdk_version, app_version, device, props, client_ts, ts_corrected, "
                "received_at, ip_hash FROM track_event ORDER BY event_name"
            )
        )
        return [dict(row._mapping) for row in result]


def row_count(engine) -> int:
    with engine.connect() as conn:
        return int(conn.execute(text("SELECT count(*) FROM track_event")).scalar_one())


def sample_identity() -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    return uuid.uuid4(), uuid.uuid4(), uuid.uuid4()


def b64url_decode(raw: str) -> bytes:
    return base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4))
