"""阈值配置领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用。

审批位移上限（启用方案）时，若该阈值方案已关联载荷基准评估单
（``/api/baseline/evaluations`` 建立关联，或动作上下文携带评估申请编号），
则走静载基准联动：消费完整评估单、签发限值并固化所用基准轮次，再把新的
位移上限回写到本模块记录。未关联评估单时保持基类的通用动作行为。
"""
from __future__ import annotations

from typing import Any

from app.services.base import BaseModuleService


class ThresholdCfgService(BaseModuleService):
    MODULE = "threshold_cfg"
    ENTITY = "阈值方案"
    OPERATION_TERM = "启用方案"
    ACTION_HOLD = None
    LIST_FIELDS = ["方案名称", "适用桥段", "位移上限", "频率上限", "登记编号", "负责人", "生效版本", "备注说明"]
    REQUIRED_FIELDS = ["方案名称", "适用桥段", "位移上限"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {
        "启用方案": "已确认",
        "审批位移上限": "已确认",
        "批准位移上限": "已确认",
        "提交确认": "待确认",
        "撤回记录": "已撤回",
    }
    NEGATIVE_ACTIONS = ["撤回记录"]
    # 这些动作语义上都是“审批/批准新位移上限”，需要基准评估单联动。
    BASELINE_APPROVE_ACTIONS = {"启用方案", "审批位移上限", "批准位移上限"}

    def _run_action(self, entry_id: int, action: str,
                    context: dict[str, Any] | None = None) -> tuple[dict[str, Any] | None, str]:
        context = context or {}
        target = self.ACTION_RULES.get(action)
        if target is None:
            return None, f"动作「{action}」不属于{self.MODULE}可执行范围"

        if action in self.BASELINE_APPROVE_ACTIONS:
            return self._approve_with_baseline(entry_id, action, target, context)

        return self._standard_transition(entry_id, action, target)

    def _standard_transition(self, entry_id: int, action: str,
                             target: str) -> tuple[dict[str, Any] | None, str]:
        entry = self.store_find(entry_id)
        if entry is None:
            return None, f"{self.ENTITY} {entry_id} 不存在或已归档"
        entry["status"] = target
        entry["pending"] = target not in ("已确认", self.STATUS_ORDER[-1])
        entry["abnormal"] = action in self.NEGATIVE_ACTIONS
        return entry, f"{self.ENTITY}已{action}"

    @staticmethod
    def store_find(entry_id: int) -> dict[str, Any] | None:
        from app.store import store

        return store.find(ThresholdCfgService.MODULE, entry_id)

    def _approve_with_baseline(
        self, entry_id: int, action: str, target: str, context: dict[str, Any]
    ) -> tuple[dict[str, Any] | None, str]:
        # 延迟导入，避免服务注册表与基准特性模块之间的导入顺序耦合。
        from app import baseline_feature

        entry = self.store_find(entry_id)
        if entry is None:
            return None, f"{self.ENTITY} {entry_id} 不存在或已归档"

        application = baseline_feature.find_application_for_threshold_entry(entry, context)
        if application is None:
            # 没有本次已关联的评估申请：沿用通用审批流转。
            entry["status"] = target
            entry["pending"] = target not in ("已确认", self.STATUS_ORDER[-1])
            entry["abnormal"] = action in self.NEGATIVE_ACTIONS
            return entry, f"{self.ENTITY}已{action}"

        result = baseline_feature.consume_application(
            application["id"],
            limit=context.get("位移上限") or context.get("limit"),
            approver=str(context.get("审批人") or context.get("approver") or ""),
            threshold_id=entry_id,
        )
        baseline_feature.write_issuance_into_threshold_entry(entry, result)
        receipt = baseline_feature.build_receipt_dict(application["id"])
        message = result["message"]
        if receipt.get("review_new_results"):
            message += f" 回执提示：{receipt['receipt_state']}——{receipt['message']}"
        return entry, message
