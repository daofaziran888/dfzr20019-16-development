"""通用接口契约；模块字段由领域服务持有，不再为每个模块复制一份模型类。"""
from __future__ import annotations

from typing import Any, Generic, TypeVar

from pydantic import BaseModel, ConfigDict, Field

T = TypeVar("T")


class PageResult(BaseModel, Generic[T]):
    items: list[T]
    total: int
    page: int = 1
    size: int = 20


class ActionResult(BaseModel):
    ok: bool
    message: str
    entry: dict[str, Any] | None = None


class EntryPayload(BaseModel):
    values: dict[str, Any] = Field(default_factory=dict)
    remark: str | None = None


class ActionPayload(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)

    action: str
    remark: str | None = None
    # 阈值审批联动静载基准评估单时可携带的上下文；其余模块忽略这些字段。
    evaluation_no: str | None = Field(default=None, alias="评估申请编号")
    evaluation_id: int | str | None = Field(default=None, alias="评估单id")
    limit: str | float | None = Field(default=None, alias="位移上限")
    approver: str | None = Field(default=None, alias="审批人")
