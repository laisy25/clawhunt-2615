"""FastAPI 应用装配。"""

from __future__ import annotations

import logging
import uuid
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy import text

from app.api.track import router as track_router
from app.config import Settings
from app.db import make_engine
from app.errors import ApiError, api_error_handler
from app.queue import Queue, get_queue

log = logging.getLogger("track.app")


def create_app(
    *,
    settings: Settings | None = None,
    engine: Any | None = None,
    queue: Queue | None = None,
) -> FastAPI:
    settings = settings or Settings.from_env()
    owns_engine = engine is None
    owns_queue = queue is None
    engine = engine or make_engine(settings.database_url)
    queue = queue or get_queue(settings)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        yield
        # 只清理由本应用创建的资源；测试注入的引擎/队列由测试自己管
        if owns_queue:
            queue.close()
        if owns_engine:
            engine.dispose()

    app = FastAPI(
        title="会员空间平台 · 埋点采集接口（S3-TRK-003）",
        version="1.0.0",
        docs_url="/docs",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.engine = engine
    app.state.queue = queue

    app.add_exception_handler(ApiError, api_error_handler)
    app.include_router(track_router)

    @app.middleware("http")
    async def request_id_middleware(request: Request, call_next):  # type: ignore[no-untyped-def]
        request.state.request_id = request.headers.get("x-request-id") or str(uuid.uuid4())
        response = await call_next(request)
        response.headers.setdefault("X-Request-Id", request.state.request_id)
        return response

    @app.get("/healthz")
    def healthz() -> JSONResponse:
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
        except Exception as exc:  # pragma: no cover - 部署期探活
            return JSONResponse(
                status_code=503, content={"status": "degraded", "database": str(exc)}
            )
        return JSONResponse(
            status_code=200,
            content={
                "status": "ok",
                "queue": type(queue).__name__,
                "pending": queue.pending_count(),
            },
        )

    return app


app = create_app()
