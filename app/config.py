"""环境变量装配（S3-TRK-003）。

平台统一约定：配置与密钥只从环境变量读取，不落代码、不写默认生产值。
本模块把散落的环境变量收成一个不可变 Settings，方便测试注入。
"""

from __future__ import annotations

import os
from dataclasses import dataclass


class ConfigError(RuntimeError):
    """缺少必需环境变量或取值非法。"""


def _env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None or value == "":
        raise ConfigError(f"缺少必需环境变量 {name}")
    return value


def _int_env(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:  # pragma: no cover - 配置错误直接失败
        raise ConfigError(f"环境变量 {name} 必须是整数，收到 {raw!r}") from exc


@dataclass(frozen=True)
class Settings:
    """采集接口与 worker 的全部可调参数。"""

    database_url: str
    token_secret: str
    ip_hash_salt: str
    redis_url: str = ""
    stream_key: str = "track:ingest"
    consumer_group: str = "track-workers"
    dead_letter_key: str = "track:ingest:dead"
    max_events_per_batch: int = 50
    max_body_bytes: int = 64 * 1024
    clock_skew_seconds: int = 24 * 3600
    worker_batch_size: int = 20
    worker_max_attempts: int = 3
    worker_retry_backoff_seconds: float = 0.05
    token_issuer: str = "s3-mini"
    token_audience: str = "member-mini"
    alert_webhook: str = ""
    trust_forwarded_for: bool = False

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            database_url=_env("TRACK_DATABASE_URL"),
            token_secret=_env("TRACK_TOKEN_SECRET"),
            ip_hash_salt=_env("TRACK_IP_HASH_SALT"),
            redis_url=os.environ.get("TRACK_REDIS_URL", ""),
            stream_key=os.environ.get("TRACK_STREAM_KEY", "track:ingest"),
            consumer_group=os.environ.get("TRACK_CONSUMER_GROUP", "track-workers"),
            dead_letter_key=os.environ.get("TRACK_DEAD_LETTER_KEY", "track:ingest:dead"),
            max_events_per_batch=_int_env("TRACK_MAX_EVENTS", 50),
            max_body_bytes=_int_env("TRACK_MAX_BODY_BYTES", 64 * 1024),
            clock_skew_seconds=_int_env("TRACK_CLOCK_SKEW_SECONDS", 24 * 3600),
            worker_batch_size=_int_env("TRACK_WORKER_BATCH", 20),
            worker_max_attempts=_int_env("TRACK_WORKER_MAX_ATTEMPTS", 3),
            worker_retry_backoff_seconds=float(
                os.environ.get("TRACK_WORKER_BACKOFF", "0.05")
            ),
            token_issuer=os.environ.get("TRACK_TOKEN_ISSUER", "s3-mini"),
            token_audience=os.environ.get("TRACK_TOKEN_AUDIENCE", "member-mini"),
            alert_webhook=os.environ.get("TRACK_ALERT_WEBHOOK", ""),
            trust_forwarded_for=os.environ.get("TRACK_TRUST_FORWARDED_FOR", "").lower()
            in ("1", "true", "yes"),
        )
