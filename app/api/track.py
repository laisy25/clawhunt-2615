"""POST /api/track/batch：采集入口。

职责边界刻意保持很窄：限额 → 解析 → 身份 → 逐条校验 → 入队 → 202。
不在这里写库，所以接口耗时与数据库压力解耦；写库由 worker 批量 COPY 完成。
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from app.errors import ApiError
from app.ingest import build_batch
from app.queue import QueueUnavailable
from app.schemas import AcceptedResponse

log = logging.getLogger("track.api")
router = APIRouter()


def _is_json_content_type(content_type: str) -> bool:
    base = content_type.split(";", 1)[0].strip().lower()
    return base == "application/json" or base.endswith("+json")


def _client_ip(request: Request) -> str | None:
    settings = request.app.state.settings
    if settings.trust_forwarded_for:
        forwarded = request.headers.get("x-forwarded-for", "")
        if forwarded:
            return forwarded.split(",", 1)[0].strip() or None
    return request.client.host if request.client else None


@router.post("/api/track/batch", status_code=202, response_model=AcceptedResponse)
async def track_batch(request: Request) -> JSONResponse:
    settings = request.app.state.settings
    queue = request.app.state.queue
    request_id = getattr(request.state, "request_id", None)

    content_type = request.headers.get("content-type", "")
    if content_type and not _is_json_content_type(content_type):
        raise ApiError(415, "unsupported_media_type", "请求体必须是 application/json")

    raw_body = await request.body()
    batch = build_batch(
        settings,
        raw_body=raw_body,
        content_encoding=request.headers.get("content-encoding", ""),
        authorization=request.headers.get("authorization"),
        anon_header=request.headers.get("x-anon-id"),
        client_ip=_client_ip(request),
        now=datetime.now(timezone.utc),
    )

    if batch.events:
        try:
            queue.publish(batch.to_queue_message())
        except QueueUnavailable as exc:
            # 队列不可用时不假装接收：客户端应重试，否则事件会静默丢失
            log.error("request_id=%s 入队失败：%s", request_id, exc)
            raise ApiError(503, "queue_unavailable", "采集队列暂不可用，请重试") from exc

    if batch.rejected:
        log.info(
            "request_id=%s batch=%s accepted=%s rejected=%s reasons=%s",
            request_id,
            batch.batch_id,
            len(batch.events),
            batch.rejected,
            batch.rejected_reasons,
        )

    payload = AcceptedResponse(
        batch_id=str(batch.batch_id),
        accepted=len(batch.events),
        rejected=batch.rejected,
        received_at=batch.received_at.isoformat(),
    )
    return JSONResponse(status_code=202, content=payload.model_dump(), headers={"X-Request-Id": str(request_id or uuid.uuid4())})
