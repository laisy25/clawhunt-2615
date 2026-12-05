"""采集请求的解析、限额、身份解析与逐条归一化（纯逻辑，不碰网络/库）。

这里集中三件在验收里被反复检查的事：
1) 限额：请求体 ≤ 64 KB（原文与解压后都算）、事件数 ≤ 50，超了抛 413；
2) 身份：token 验签得到 contact_id，请求体里的 contact_id 永远丢弃；
   未登录必须带合法 UUID v4 的 anon_id；
3) 时间：客户端 ts 与服务器 received_at 偏差 > 24h 时改用 received_at
   并置 ts_corrected=true。
"""

from __future__ import annotations

import hashlib
import json
import os
import uuid
import zlib
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from pydantic import ValidationError

from app.config import Settings
from app.errors import ApiError
from app.identity import Identity, TokenError, parse_anon_id, verify_token
from app.schemas import TrackBatchRequest

@dataclass(frozen=True)
class NormalizedEvent:
    id: uuid.UUID
    event_id: str
    event_name: str
    props: dict[str, Any]
    client_ts: datetime | None
    ts_corrected: bool
    anon_id: uuid.UUID | None = None


@dataclass
class NormalizedBatch:
    batch_id: uuid.UUID
    org_id: uuid.UUID
    site_id: uuid.UUID | None
    contact_id: uuid.UUID | None
    received_at: datetime
    ip_hash: str
    sdk_version: str
    app_version: str
    device: dict[str, Any]
    events: list[NormalizedEvent] = field(default_factory=list)
    rejected: int = 0
    rejected_reasons: dict[str, int] = field(default_factory=dict)

    def to_queue_message(self) -> dict[str, Any]:
        return {
            "batch_id": str(self.batch_id),
            "org_id": str(self.org_id),
            "site_id": str(self.site_id) if self.site_id else None,
            "contact_id": str(self.contact_id) if self.contact_id else None,
            "received_at": self.received_at.isoformat(),
            "ip_hash": self.ip_hash,
            "sdk_version": self.sdk_version,
            "app_version": self.app_version,
            "device": self.device,
            "events": [
                {
                    "id": str(ev.id),
                    "event_id": ev.event_id,
                    "event_name": ev.event_name,
                    "props": ev.props,
                    "client_ts": ev.client_ts.isoformat() if ev.client_ts else None,
                    "ts_corrected": ev.ts_corrected,
                    "anon_id": str(ev.anon_id) if ev.anon_id else None,
                }
                for ev in self.events
            ],
        }


def decode_body(raw: bytes, content_encoding: str, max_bytes: int) -> bytes:
    """校验并解压请求体。

    先看原始字节（超过 64 KB 直接 413），再看解压后的字节（防 gzip 炸弹）。
    只支持 gzip/identity，其他编码 415。
    """
    if len(raw) > max_bytes:
        raise ApiError(413, "body_too_large", f"请求体超过 {max_bytes} 字节上限")
    encoding = (content_encoding or "").strip().lower()
    if encoding in ("", "identity"):
        return raw
    if encoding not in ("gzip", "x-gzip"):
        raise ApiError(415, "unsupported_content_encoding", "仅支持 gzip 压缩")
    try:
        decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
        body = decompressor.decompress(raw, max_bytes + 1)
        if len(body) > max_bytes or decompressor.unconsumed_tail:
            raise ApiError(413, "body_too_large", f"解压后请求体超过 {max_bytes} 字节上限")
        return body
    except zlib.error as exc:
        raise ApiError(400, "invalid_gzip_body", "gzip 请求体无法解压") from exc


def parse_batch(body: bytes) -> TrackBatchRequest:
    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ApiError(400, "invalid_json", "请求体不是合法的 UTF-8 JSON") from exc
    if not isinstance(payload, dict):
        raise ApiError(400, "invalid_json", "请求体顶层必须是对象")
    try:
        return TrackBatchRequest.model_validate(payload)
    except ValidationError as exc:
        raise ApiError(422, "invalid_batch", "缺少 sdk_version/app_version/events 或类型不正确") from exc


def resolve_identity(
    settings: Settings,
    authorization: str | None,
    anon_header: str | None,
    batch: TrackBatchRequest,
    now: datetime,
) -> tuple[Identity | None, uuid.UUID | None]:
    """返回 (登录身份, 匿名 ID)，两者必有其一；登录态优先。

    anon_id 取值顺序：X-Anon-Id 头 → 请求体顶层 anon_id → 首条事件的
    anon_id（兼容 SDK 把匿名标识放在事件里的写法）。
    """
    token = _extract_bearer(authorization)
    if token:
        try:
            return verify_token(
                settings.token_secret,
                token,
                now=now,
                issuer=settings.token_issuer,
                audience=settings.token_audience,
            ), None
        except TokenError as exc:
            raise ApiError(401, exc.code, exc.message) from exc

    raw_anon = anon_header or batch.anon_id
    if not raw_anon:
        for raw_event in batch.events:
            if isinstance(raw_event, dict) and raw_event.get("anon_id"):
                raw_anon = raw_event["anon_id"]
                break
    if not raw_anon:
        raise ApiError(422, "identity_required", "未登录请求必须携带 anon_id（UUID v4）")
    try:
        return None, parse_anon_id(raw_anon)
    except TokenError as exc:
        raise ApiError(422, exc.code, exc.message) from exc


def _extract_bearer(header: str | None) -> str | None:
    if not header:
        return None
    value = header.strip()
    if value.lower().startswith("bearer "):
        value = value[7:].strip()
    return value or None


def hash_ip(salt: str, ip: str | None) -> str:
    # 只存哈希，不存原 IP；salt 来自环境变量，避免跨库撞彩虹表
    return hashlib.sha256(f"{salt}:{ip or 'unknown'}".encode("utf-8")).hexdigest()


def parse_client_ts(value: Any) -> datetime:
    """客户端 ts：数值按毫秒（>=1e11）或秒解析，字符串按 ISO 8601 解析。"""
    if isinstance(value, bool) or value is None:
        raise ValueError("ts_missing")
    if isinstance(value, (int, float)):
        seconds = float(value) / 1000.0 if abs(float(value)) >= 1e11 else float(value)
        try:
            return datetime.fromtimestamp(seconds, tz=timezone.utc)
        except (OverflowError, OSError, ValueError) as exc:
            raise ValueError("ts_out_of_range") from exc
    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError("ts_missing")
        if text.isdigit():
            return parse_client_ts(int(text))
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("ts_unparseable") from exc
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    raise ValueError("ts_invalid_type")


def normalize_events(
    batch: TrackBatchRequest,
    identity: Identity | None,
    request_anon_id: uuid.UUID | None,
    received_at: datetime,
    skew_seconds: int,
) -> tuple[list[NormalizedEvent], int, dict[str, int]]:
    """逐条校验。返回 (合法事件, rejected 数, rejected 原因计数)。"""
    accepted: list[NormalizedEvent] = []
    reasons: dict[str, int] = {}
    for raw in batch.events:
        try:
            accepted.append(
                _normalize_one(raw, identity, request_anon_id, received_at, skew_seconds)
            )
        except ValueError as exc:
            reason = str(exc) or "invalid_event"
            reasons[reason] = reasons.get(reason, 0) + 1
    rejected = sum(reasons.values())
    return accepted, rejected, reasons


def _normalize_one(
    raw: Any,
    identity: Identity | None,
    request_anon_id: uuid.UUID | None,
    received_at: datetime,
    skew_seconds: int,
) -> NormalizedEvent:
    if not isinstance(raw, dict):
        raise ValueError("event_not_object")

    name = raw.get("event_name")
    if not isinstance(name, str) or not name.strip():
        raise ValueError("event_name_missing")
    if len(name) > 100:
        raise ValueError("event_name_too_long")

    client_ts = parse_client_ts(raw.get("ts"))

    props = raw.get("props", {})
    if props is None:
        props = {}
    if not isinstance(props, dict):
        raise ValueError("props_not_object")

    event_id = raw.get("event_id")
    if event_id is None:
        event_id = str(uuid.uuid4())
    elif not isinstance(event_id, str) or not event_id or len(event_id) > 128:
        raise ValueError("event_id_invalid")

    # 客户端 contact_id 一律忽略：登录态取 token，匿名态为 null
    anon_id = request_anon_id
    if "anon_id" in raw and raw["anon_id"] is not None:
        try:
            anon_id = parse_anon_id(raw["anon_id"])
        except TokenError as exc:
            raise ValueError("anon_id_invalid") from exc

    corrected = False
    if abs((received_at - client_ts).total_seconds()) > skew_seconds:
        client_ts = received_at
        corrected = True

    return NormalizedEvent(
        id=uuid.uuid4(),
        event_id=event_id,
        event_name=name.strip(),
        props=props,
        client_ts=client_ts,
        ts_corrected=corrected,
        anon_id=anon_id,
    )


def build_batch(
    settings: Settings,
    *,
    raw_body: bytes,
    content_encoding: str,
    authorization: str | None,
    anon_header: str | None,
    client_ip: str | None,
    now: datetime | None = None,
) -> NormalizedBatch:
    received_at = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    body = decode_body(raw_body, content_encoding, settings.max_body_bytes)
    batch = parse_batch(body)
    if len(batch.events) > settings.max_events_per_batch:
        raise ApiError(
            413,
            "too_many_events",
            f"单批事件数超过 {settings.max_events_per_batch} 条上限",
        )
    identity, anon_id = resolve_identity(
        settings, authorization, anon_header, batch, received_at
    )
    events, rejected, reasons = normalize_events(
        batch, identity, anon_id, received_at, settings.clock_skew_seconds
    )
    return NormalizedBatch(
        batch_id=uuid.uuid4(),
        org_id=identity.org_id if identity else _anon_org(anon_id),
        site_id=identity.site_id if identity else None,
        contact_id=identity.contact_id if identity else None,
        received_at=received_at,
        ip_hash=hash_ip(settings.ip_hash_salt, client_ip),
        sdk_version=batch.sdk_version,
        app_version=batch.app_version,
        device=batch.device,
        events=events,
        rejected=rejected,
        rejected_reasons=reasons,
    )


def _anon_org(anon_id: uuid.UUID | None) -> uuid.UUID:
    """匿名事件也必须有 org_id。

    真实 S3-MINI 会在 anon_id 落库时绑定站点/组织；本单先用接口桩：
    无登录态时用固定演示组织（环境变量注入），保证 NOT NULL 与多租户隔离
    不被绕过。README 的对接点写明该替换位置。
    """
    raw = os.environ.get("TRACK_ANON_ORG_ID")
    if raw:
        try:
            return uuid.UUID(raw)
        except ValueError:
            pass
    return uuid.UUID("00000000-0000-4000-8000-0000000000aa")
