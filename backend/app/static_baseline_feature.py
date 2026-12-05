"""别名模块：静载试验基准文件导入特性（与 app.baseline_feature 同一实现）。"""
from app.baseline_feature import *  # noqa: F401,F403
from app.baseline_feature import (  # noqa: F401
    approve_evaluation,
    approve_threshold,
    build_receipt_dict as get_receipt,
    create_evaluation,
    import_baseline,
    register_step,
    router,
)
