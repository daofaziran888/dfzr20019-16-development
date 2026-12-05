"""领域服务注册表：通用资源路由按模块 key 分派到独立业务服务。"""
from __future__ import annotations

from app.services.base import BaseModuleService
from app.services.sensor import SensorService
from app.services.bridge_seg import BridgeSegService
from app.services.raw_reading import RawReadingService
from app.services.agg_batch import AggBatchService
from app.services.anomaly_detect import AnomalyDetectService
from app.services.push_target import PushTargetService
from app.services.delivery import DeliveryService
from app.services.retry_queue import RetryQueueService
from app.services.filter_rule import FilterRuleService
from app.services.calibration import CalibrationService
from app.services.quality_flag import QualityFlagService
from app.services.transform import TransformService
from app.services.scada_link import ScadaLinkService
from app.services.threshold_cfg import ThresholdCfgService
from app.services.static_baseline import StaticBaselineService
from app.services.periodic import PeriodicService
from app.services.event_log import EventLogService
from app.services.dispatch_lease import DispatchLeaseService
from app.services.stats import StatsService

SERVICES: dict[str, BaseModuleService] = {
    "sensor": SensorService(),
    "bridge_seg": BridgeSegService(),
    "raw_reading": RawReadingService(),
    "agg_batch": AggBatchService(),
    "anomaly_detect": AnomalyDetectService(),
    "push_target": PushTargetService(),
    "delivery": DeliveryService(),
    "retry_queue": RetryQueueService(),
    "filter_rule": FilterRuleService(),
    "calibration": CalibrationService(),
    "quality_flag": QualityFlagService(),
    "transform": TransformService(),
    "scada_link": ScadaLinkService(),
    "threshold_cfg": ThresholdCfgService(),
    "static_baseline": StaticBaselineService(),
    "periodic": PeriodicService(),
    "event_log": EventLogService(),
    "dispatch_lease": DispatchLeaseService(),
    "stats": StatsService(),
}


def service_for(module: str) -> BaseModuleService | None:
    return SERVICES.get(module)
