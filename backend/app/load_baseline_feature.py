"""别名模块：载荷基准评估联动特性（与 app.baseline_feature 同一实现）。"""
from app.baseline_feature import *  # noqa: F401,F403
from app.baseline_feature import (  # noqa: F401
    consume_application,
    create_evaluation,
    import_baseline,
    register_step,
    router,
)
