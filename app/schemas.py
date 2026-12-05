"""请求/响应模型。

请求体固定为 {sdk_version, app_version, device, events}，另外为了兼容
匿名场景，允许顶层可选 anon_id（也可用 X-Anon-Id 头）。events 逐条校验，
非法条目计入 rejected，但不会让整批失败——除非条数/体积越界（413）。
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class TrackBatchRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")

    sdk_version: str = Field(min_length=1, max_length=32)
    app_version: str = Field(min_length=1, max_length=64)
    device: dict[str, Any] = Field(default_factory=dict)
    events: list[Any]
    anon_id: str | None = None


class AcceptedResponse(BaseModel):
    batch_id: str
    accepted: int
    rejected: int
    received_at: str
