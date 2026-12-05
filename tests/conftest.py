"""pytest 夹具：真实 PostgreSQL 16（Alembic 迁移建表）+ 真实 Redis Stream。

为什么用迁移而不是 create_all：AC4 要求「事件最终写入 track_event」，
只有跑交付里那份迁移，才能证明迁移与模型一致、worker 的 COPY 列顺序正确。
Redis 不可用时，依赖真实 Stream 的用例会 skip（并给出可操作提示），
其余用例改用内存队列照常覆盖业务规则。
"""

from __future__ import annotations

import os
import sys
import uuid
from pathlib import Path

import pytest
import redis as redis_lib
from alembic import command
from alembic.config import Config as AlembicConfig
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.engine import Engine

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

TEST_DSN = os.environ.get(
    "TRACK_TEST_DATABASE_URL",
    "postgresql+psycopg://postgres@127.0.0.1:55497/track2615_test",
)
REDIS_URL = os.environ.get("TRACK_TEST_REDIS_URL", "redis://127.0.0.1:6391/15")
from tests.helpers import IP_SALT, TOKEN_SECRET  # noqa: E402

os.environ["TRACK_DATABASE_URL"] = TEST_DSN
os.environ["TRACK_TOKEN_SECRET"] = TOKEN_SECRET
os.environ["TRACK_IP_HASH_SALT"] = IP_SALT

from app.config import Settings  # noqa: E402
from app.db import make_engine  # noqa: E402
from app.main import create_app  # noqa: E402
from app.queue import MemoryQueue, RedisStreamQueue  # noqa: E402

BUSINESS_TABLES = "track_event"


def _redis_client():
    return redis_lib.Redis.from_url(
        REDIS_URL, decode_responses=True, protocol=2, socket_connect_timeout=2
    )


def _redis_available() -> bool:
    try:
        return bool(_redis_client().ping())
    except Exception:
        return False


REDIS_AVAILABLE = _redis_available()
if REDIS_AVAILABLE:
    try:
        _redis_client().flushdb()
    except Exception:  # pragma: no cover - 只影响测试隔离
        REDIS_AVAILABLE = False


@pytest.fixture(scope="session")
def engine() -> Engine:
    eng = make_engine(TEST_DSN, pool_size=3)
    try:
        with eng.connect() as conn:
            version = conn.execute(text("show server_version")).scalar_one()
    except Exception as exc:  # pragma: no cover - 起库失败时给可操作提示
        pytest.fail(
            f"连不上测试库 {TEST_DSN}（{exc}）。先起 PostgreSQL 16 实例，"
            "或设置 TRACK_TEST_DATABASE_URL。"
        )
    print(f"\n[fixture] PostgreSQL {version} dsn={TEST_DSN}")
    with eng.begin() as conn:
        conn.execute(text("DROP SCHEMA public CASCADE"))
        conn.execute(text("CREATE SCHEMA public"))
    cfg = AlembicConfig(str(ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(ROOT / "migrations"))
    command.upgrade(cfg, "head")
    yield eng
    eng.dispose()


@pytest.fixture(autouse=True)
def clean_table(engine: Engine):
    with engine.begin() as conn:
        conn.execute(text(f"TRUNCATE TABLE {BUSINESS_TABLES} RESTART IDENTITY CASCADE"))
    yield


@pytest.fixture()
def settings() -> Settings:
    return Settings(
        database_url=TEST_DSN,
        token_secret=TOKEN_SECRET,
        ip_hash_salt=IP_SALT,
        redis_url=REDIS_URL,
        stream_key=f"track:test:{uuid.uuid4().hex}",
        consumer_group="track-test-workers",
        dead_letter_key=f"track:test:{uuid.uuid4().hex}:dead",
    )


@pytest.fixture()
def memory_queue() -> MemoryQueue:
    return MemoryQueue()


@pytest.fixture()
def redis_queue(settings: Settings):
    if not REDIS_AVAILABLE:
        pytest.skip("测试机没有可用 Redis（设置 TRACK_TEST_REDIS_URL 后重跑）")
    queue = RedisStreamQueue(
        settings.redis_url,
        settings.stream_key,
        settings.consumer_group,
        settings.dead_letter_key,
    )
    yield queue
    client = _redis_client()
    client.delete(settings.stream_key, settings.dead_letter_key)
    queue.close()


@pytest.fixture()
def app(engine: Engine, settings: Settings, memory_queue: MemoryQueue):
    return create_app(settings=settings, engine=engine, queue=memory_queue)


@pytest.fixture()
def client(app) -> TestClient:
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture()
def redis_app(engine: Engine, settings: Settings, redis_queue):
    return create_app(settings=settings, engine=engine, queue=redis_queue)


@pytest.fixture()
def redis_client(redis_app) -> TestClient:
    with TestClient(redis_app) as test_client:
        yield test_client
