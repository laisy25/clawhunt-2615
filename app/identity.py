"""小程序会话 token 的接口桩（S3-MINI 登录签发，本单只校验签名）。

对接点：真实实现由 S3-MINI 的登录接口签发，本单约定 token 为

    v1.<base64url(payload)>.<base64url(hmac_sha256(secret, "v1."+payload))>

payload 至少包含 {sub, org_id, site_id, iat, exp, iss, aud}。验签通过后
sub 即 contact_id 的来源；客户端请求体里的 contact_id 一律丢弃。

替换方式：把 `verify_token` 换成读取 S3-MINI 的公钥/JWKS 即可，路由层不用动。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone


class TokenError(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class Identity:
    contact_id: uuid.UUID
    org_id: uuid.UUID
    site_id: uuid.UUID | None


def _b64encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64decode(raw: str) -> bytes:
    padding = "=" * (-len(raw) % 4)
    return base64.urlsafe_b64decode(raw + padding)


def _sign(secret: str, signing_input: str) -> str:
    digest = hmac.new(secret.encode("utf-8"), signing_input.encode("ascii"), hashlib.sha256)
    return _b64encode(digest.digest())


def issue_token(
    secret: str,
    *,
    contact_id: uuid.UUID | str,
    org_id: uuid.UUID | str,
    site_id: uuid.UUID | str | None = None,
    ttl_seconds: int = 3600,
    now: datetime | None = None,
    iss: str = "s3-mini",
    aud: str = "member-mini",
) -> str:
    """测试/联调用签发函数：模拟 S3-MINI 登录签发，用于生成合法 token。"""
    issued = int((now or datetime.now(timezone.utc)).timestamp())
    payload = {
        "sub": str(contact_id),
        "org_id": str(org_id),
        "site_id": str(site_id) if site_id else None,
        "iat": issued,
        "exp": issued + ttl_seconds,
        "iss": iss,
        "aud": aud,
    }
    body = _b64encode(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode())
    return f"v1.{body}.{_sign(secret, 'v1.' + body)}"


def verify_token(
    secret: str,
    token: str,
    *,
    now: datetime | None = None,
    issuer: str = "s3-mini",
    audience: str = "member-mini",
) -> Identity:
    parts = token.split(".")
    if len(parts) != 3 or parts[0] != "v1":
        raise TokenError("invalid_token", "token 格式不正确")
    signing_input = f"v1.{parts[1]}"
    expected = _sign(secret, signing_input)
    if not hmac.compare_digest(expected, parts[2]):
        raise TokenError("invalid_token", "token 签名校验失败")
    try:
        payload = json.loads(_b64decode(parts[1]))
    except (ValueError, json.JSONDecodeError) as exc:
        raise TokenError("invalid_token", "token 载荷不可解析") from exc
    current = int((now or datetime.now(timezone.utc)).timestamp())
    exp = payload.get("exp")
    if not isinstance(exp, int) or exp <= current:
        raise TokenError("token_expired", "token 已过期")
    if payload.get("iss") != issuer or payload.get("aud") != audience:
        raise TokenError("invalid_token", "token 签发方/受众不匹配")
    try:
        contact_id = uuid.UUID(str(payload.get("sub")))
        org_id = uuid.UUID(str(payload.get("org_id")))
        raw_site = payload.get("site_id")
        site_id = uuid.UUID(str(raw_site)) if raw_site else None
    except (ValueError, TypeError, AttributeError) as exc:
        raise TokenError("invalid_token", "token 缺少合法的会员/组织标识") from exc
    return Identity(contact_id=contact_id, org_id=org_id, site_id=site_id)


def parse_anon_id(raw: object) -> uuid.UUID:
    """anon_id 必须是 UUID v4（大小写不敏感，但必须带 v4 版本位）。"""
    if not isinstance(raw, str):
        raise TokenError("invalid_anon_id", "anon_id 必须是字符串形式的 UUID v4")
    try:
        parsed = uuid.UUID(raw)
    except (ValueError, AttributeError, TypeError) as exc:
        raise TokenError("invalid_anon_id", "anon_id 不是合法的 UUID") from exc
    if parsed.version != 4:
        raise TokenError("invalid_anon_id", "anon_id 必须是 UUID v4")
    return parsed
