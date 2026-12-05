"""同步 SQLAlchemy 2 引擎（psycopg3 驱动）。

采集接口本身不直接写库：校验后只入队（Redis Stream）并返回 202。
真正落库在 worker 里用 COPY 批量完成，所以这里只提供引擎与连接工厂。
"""

from __future__ import annotations

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker


def make_engine(database_url: str, pool_size: int = 5, pool_pre_ping: bool = True) -> Engine:
    return create_engine(
        database_url,
        pool_size=pool_size,
        max_overflow=pool_size,
        pool_pre_ping=pool_pre_ping,
        future=True,
    )


def make_session_factory(engine: Engine) -> sessionmaker[Session]:
    return sessionmaker(bind=engine, expire_on_commit=False, future=True)
