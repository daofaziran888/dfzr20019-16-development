"""静载试验基准（逐步登记）模块服务。

通用 ``/api/intake/static_baseline`` 契约用于评估员按“试验编号 + 加载步骤”
登记单条参考挠度；领域校验（桥段/载荷级别对应、别段同名步拒绝）复用
``app.baseline_feature`` 的台账逻辑，登记结果同时保存在通用模块记录中，
以便 ``/api/static_baseline`` 资源查询与导出。完整文件导入、轮次与评估单
流程见 ``app.baseline_feature``。
"""
from __future__ import annotations

from typing import Any

from app.services.base import BaseModuleService
from app.store import store


class StaticBaselineService(BaseModuleService):
    MODULE = "static_baseline"
    ENTITY = "静载基准挠度记录"
    OPERATION_TERM = "登记基准"
    ACTION_HOLD = None
    LIST_FIELDS = [
        "试验编号", "加载步骤", "参考挠度", "桥段", "载荷级别", "单位",
        "登记编号", "负责人", "生效版本", "备注说明",
    ]
    REQUIRED_FIELDS = ["试验编号", "加载步骤", "参考挠度"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"登记基准": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def _create_entry(self, values: dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
        missing = [
            field for field in self.REQUIRED_FIELDS
            if not str(values.get(field) or "").strip()
        ]
        if missing:
            return None, missing

        # 领域校验与台账登记：桥段/载荷级别不匹配会抛出 HTTPException(409)，
        # 由 intake 路由透传为明确的拒绝响应。
        from app import baseline_feature

        baseline_feature.register_step(values)

        rows = store.rows(self.MODULE)
        entry = {"id": max((int(row.get("id", 0)) for row in rows), default=0) + 1}
        entry.update({field: values.get(field) for field in self.LIST_FIELDS})
        entry["status"] = self.STATUS_ORDER[0]
        entry["pending"] = True
        entry["abnormal"] = False
        rows.append(entry)
        return entry, []
