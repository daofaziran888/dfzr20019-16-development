"""静载试验基准文件入库与载荷基准评估联动。

面向“异常检测缺少静载试验基准导入能力”的领域扩展，复刻 dispatch_feature 的
 durable feature 形态：独立 sqlite 库、单事务写入、可直接调用的领域函数与
 FastAPI 路由。

业务规则（与任务场景一一对应）：
1. 试验基准文件按“试验编号 + 加载步骤”登记参考挠度，每个成功导入形成一个
   不可变“基准轮次”，轮次内保存完整步骤快照。
2. 一个加载步只接受其试验所对应桥段与载荷级别的数据；别段同名加载步在
   导入/登记时被明确拒绝（HTTP 409 / 领域 HTTPException）。
3. 导入发现缺失中间加载步等问题时，文件原文与已检步骤随失败记录保留，
   失败原因可通过导入记录取回；缺步试验不会成为有效基准。补传产生新的
   成功轮次，原失败记录依旧可查。
4. 同一试验编号 + 同一报文内容（sha256）的成功基准再次送达时复用原轮次，
   不产生重复轮次/步骤。
5. 阈值方案审批位移上限时消费完整的载荷基准评估单，签发限值记录并固化
   当时所用基准轮次（导入 id、轮次号、内容指纹、步骤快照），可供核查。
6. 选中 F4 之后发生补测（同试验出现更新轮次）的评估申请，回执同时说明
   原上限依据已获批、以及新实验结果需要复核。

存储路径由环境变量 ``BASELINE_DB`` 覆盖（测试使用临时目录），默认
``runtime/baseline.sqlite3``。
"""
from __future__ import annotations

import hashlib
import io
import json
import os
import re
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping

from fastapi import APIRouter, Body, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field

from app.store import store

router = APIRouter(tags=["静载试验基准"])

DEFAULT_DB = "runtime/baseline.sqlite3"

# ---------------------------------------------------------------------------
# 字段别名：接口同时接受中文契约字段与常见英文键，降低对接成本。
# ---------------------------------------------------------------------------
ALIASES: dict[str, tuple[str, ...]] = {
    "test_no": (
        "试验编号", "试验号", "试验编码", "测试编号", "基准编号", "试验批次",
        "test_no", "test_id", "test_code", "testcode", "experiment_no",
        "experiment_id", "reference", "编号",
    ),
    "segment": (
        "桥段", "适用桥段", "桥梁分段", "分段", "段号", "桥段", "所在桥段",
        "bridge_segment", "bridge_seg", "bridge_section", "segment", "bridge",
        "span", "section",
    ),
    "load_level": (
        "载荷级别", "载荷等级", "加载级别", "加载等级", "载荷级", "加载级",
        "load_level", "load_stage", "load_grade", "load_phase", "level",
    ),
    "step_no": (
        "加载步骤", "加载步", "加载序号", "步骤", "步号", "加载分级",
        "step_no", "step", "step_code", "step_index", "loading_step",
        "load_step", "stage",
    ),
    "deflection": (
        "参考挠度", "挠度", "挠度值", "参考挠度值", "参考挠度(mm)",
        "参考挠度（mm）", "挠度毫米", "reference_deflection", "ref_deflection",
        "deflection_mm", "deflection", "deflection_value", "displacement",
    ),
    "unit": ("单位", "计量单位", "挠度单位", "unit", "uom", "mm_unit"),
    "message": (
        "报文内容", "报文", "报文原文", "文件内容", "文件原文", "基准文件",
        "内容", "原始内容", "raw_content", "raw_message", "message", "content",
        "payload", "body", "text", "file_content",
    ),
    "filename": (
        "文件名称", "文件名", "文件", "基准文件名", "filename", "file_name",
        "file", "name",
    ),
    "steps": (
        "加载步骤列表", "加载步骤", "加载步", "步骤列表", "基准步骤", "挠度记录",
        "参考挠度列表", "steps", "step_list", "records", "items", "rows", "load_steps",
    ),
    "expected": (
        "应有加载步", "期望加载步骤", "加载步骤序列", "步骤序列", "应有步骤",
        "expected_steps", "expected_step_nos", "expected", "step_sequence",
    ),
    "evaluator": (
        "评估员", "评估人", "评估人员", "评估师", "evaluator", "reviewer",
        "assessor", "operator",
    ),
    "application_no": (
        "评估申请编号", "评估单编号", "载荷基准评估单编号", "载荷基准评估单",
        "评估单号", "申请编号", "评估申请号", "评估申请", "application_no",
        "evaluation_no", "eval_no", "evaluation_id_no",
    ),
    "evaluation_id": ("评估单id", "评估申请id", "评估单ID", "evaluation_id", "application_id", "eval_id"),
    "baseline_import_id": (
        "基准导入id", "基准导入编号", "基准轮次导入id", "导入记录id", "选定基准id",
        "baseline_import_id", "import_id", "round_id", "baseline_id", "selected_import_id",
    ),
    "round_no": ("基准轮次", "轮次号", "轮次", "基准轮号", "round_no", "round_number", "round"),
    "threshold_id": (
        "阈值方案编号", "阈值方案id", "阈值方案ID", "阈值id", "阈值记录id",
        "方案id", "阈值方案", "threshold_id", "threshold_entry_id",
        "threshold_cfg_id", "scheme_id", "threshold_pk",
    ),
    "threshold_name": (
        "方案名称", "阈值方案名称", "阈值方案名", "threshold_name",
        "scheme_name", "threshold", "plan_name",
    ),
    "limit": (
        "位移上限", "位移限值", "限值", "新位移上限", "批准位移上限",
        "上限", "位移上限毫米", "limit_mm", "displacement_limit", "limit",
        "upper_limit", "new_limit",
    ),
    "approver": (
        "审批人", "批准人", "审批员", "审批人姓名", "批准人姓名", "approver",
        "approved_by", "reviewer_name",
    ),
    "remark": ("备注说明", "备注", "说明", "remark", "note", "comments", "comment"),
}

_ALIAS_LOOKUP: dict[str, str] = {}
for _canonical, _names in ALIASES.items():
    for _name in _names:
        _ALIAS_LOOKUP[_name.strip().casefold().replace(" ", "_")] = _canonical


def _pick(data: Mapping[str, Any] | None, canonical: str, default: Any = None) -> Any:
    """按别名顺序从请求字典中取第一个非空值。"""
    if not data:
        return default
    for name in ALIASES.get(canonical, (canonical,)):
        if name in data and data[name] not in (None, ""):
            return data[name]
    for key, value in data.items():
        if value in (None, ""):
            continue
        mapped = _ALIAS_LOOKUP.get(str(key).strip().casefold().replace(" ", "_"))
        if mapped == canonical or str(key).strip() == canonical:
            return value
    return default


def _as_dict(data: Any) -> dict[str, Any]:
    if data is None:
        return {}
    if isinstance(data, BaseModel):
        dumped = data.model_dump(by_alias=True)
        extra = getattr(data, "model_extra", None) or {}
        for key, value in extra.items():
            dumped.setdefault(key, value)
        return dict(dumped)
    if isinstance(data, Mapping):
        return dict(data)
    return {}


# ---------------------------------------------------------------------------
# 数值 / 步骤序号解析
# ---------------------------------------------------------------------------
_CN_DIGITS = {"零": 0, "一": 1, "二": 2, "两": 2, "三": 3, "四": 4, "五": 5,
              "六": 6, "七": 7, "八": 8, "九": 9}


def _cn_number(text: str) -> int | None:
    """解析“第三级/第十二步”中的中文数字（0-99）。"""
    if not text:
        return None
    if "十" in text:
        left, _, right = text.partition("十")
        tens = _CN_DIGITS.get(left, 1 if left == "" else None)
        ones = _CN_DIGITS.get(right, 0 if right == "" else None)
        if tens is None or ones is None:
            return None
        return tens * 10 + ones
    digits = [_CN_DIGITS.get(ch) for ch in text]
    if all(d is not None for d in digits) and digits:
        value = 0
        for d in digits:
            value = value * 10 + d
        return value
    return None


def parse_deflection(value: Any) -> float:
    """把 '8'、'10mm'、'8.5 毫米' 等解析为毫米数值。"""
    if isinstance(value, bool):
        raise ValueError("布尔值不是有效的参考挠度")
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if not text:
        raise ValueError("参考挠度为空")
    cleaned = text.replace(",", "")
    match = re.search(r"[-+]?\d+(?:\.\d+)?", cleaned)
    if match:
        return float(match.group(0))
    cn = _cn_number(text)
    if cn is not None:
        return float(cn)
    raise ValueError(f"参考挠度「{text}」不是有效数值")


def step_order(label: Any, fallback: int = 0) -> int:
    """推导加载步骤的次序，用于检测中间缺步。"""
    if isinstance(label, bool):
        return fallback
    if isinstance(label, (int, float)):
        return int(label)
    text = str(label).strip()
    nums = re.findall(r"\d+", text)
    if nums:
        return int(nums[-1])
    cn_match = re.search(r"[零一二两三四五六七八九十]+", text)
    if cn_match:
        cn = _cn_number(cn_match.group(0))
        if cn is not None:
            return cn
    return fallback


def _display_number(value: float) -> Any:
    return int(value) if float(value).is_integer() else round(value, 6)


# ---------------------------------------------------------------------------
# 报文解析：结构化步骤、JSON 报文、CSV/TSV 与逐行文本
# ---------------------------------------------------------------------------
def _normalize_step(raw: Any, index: int, header: dict[str, Any]) -> dict[str, Any]:
    if isinstance(raw, str):
        parts = re.split(r"[,\t，:：\s]+", raw.strip())
        raw = {"加载步骤": parts[0] if parts else f"第{index + 1}步",
               "参考挠度": parts[1] if len(parts) > 1 else None}
    if not isinstance(raw, Mapping):
        raise ValueError(f"第 {index + 1} 个加载步数据格式无法识别")
    step_no = _pick(raw, "step_no", default=None)
    if step_no is None or str(step_no).strip() == "":
        step_no = f"第{index + 1}步"
    step_no = str(step_no).strip()
    deflection_raw = _pick(raw, "deflection", default=None)
    deflection = parse_deflection(deflection_raw)
    unit = str(_pick(raw, "unit", default="mm") or "mm").strip()
    segment = str(_pick(raw, "segment", default="") or "").strip()
    load_level = str(_pick(raw, "load_level", default="") or "").strip()
    return {
        "step_no": step_no,
        "order": step_order(step_no, index + 1),
        "deflection": deflection,
        "deflection_text": str(deflection_raw if deflection_raw is not None else _display_number(deflection)),
        "unit": unit,
        "segment": segment,
        "load_level": load_level,
        "raw": dict(raw),
    }


def _steps_from_object(obj: Any) -> list[Any]:
    if isinstance(obj, list):
        return obj
    if isinstance(obj, Mapping):
        nested = _pick(obj, "steps", default=None)
        if isinstance(nested, list):
            return nested
        if _pick(obj, "step_no", default=None) is not None and _pick(obj, "deflection", default=None) is not None:
            return [obj]
    return []


def parse_message_steps(content: str) -> list[Any]:
    text = (content or "").strip()
    if not text:
        return []
    # 1) JSON 报文
    try:
        return _steps_from_object(json.loads(text))
    except (json.JSONDecodeError, ValueError, TypeError):
        pass
    # 2) CSV / TSV（含中文逗号表头）
    sample = text.replace("，", ",")
    if any(delim in sample for delim in (",", "\t", ";", "；")):
        delimiter = "\t" if "\t" in sample else (
            ";" if ";" in sample or "；" in text else ","
        )
        reader = csv_reader(sample, delimiter)
        rows = list(reader)
        if rows and isinstance(rows[0], Mapping):
            return list(rows)
    # 3) 逐行 “步骤 挠度”
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if lines:
        parsed_lines: list[Any] = []
        for line in lines:
            parts = re.split(r"[,\t，;；:：\s]+", line)
            if len(parts) >= 2:
                parsed_lines.append({"加载步骤": parts[0], "参考挠度": parts[1]})
        if parsed_lines:
            return parsed_lines
    return []


def csv_reader(text: str, delimiter: str):
    import csv

    return csv.DictReader(io.StringIO(text), delimiter=delimiter)


def prepare_import(data: Mapping[str, Any]) -> dict[str, Any]:
    """把多种请求形态归一化为导入计划；不做持久化。"""
    payload = _as_dict(data)
    test_no = str(_pick(payload, "test_no", default="") or "").strip()
    segment = str(_pick(payload, "segment", default="") or "").strip()
    load_level = str(_pick(payload, "load_level", default="") or "").strip()
    filename = str(_pick(payload, "filename", default="") or "").strip()
    remark = str(_pick(payload, "remark", default="") or "").strip()
    raw_message = _pick(payload, "message", default=None)
    raw_message = "" if raw_message is None else str(raw_message)

    expected_raw = _pick(payload, "expected", default=None)
    expected = [str(x).strip() for x in (expected_raw or []) if str(x).strip()] if isinstance(
        expected_raw, (list, tuple)
    ) else ([str(expected_raw).strip()] if expected_raw else [])

    explicit_steps = _pick(payload, "steps", default=None)
    step_sources: list[Any] = []
    if isinstance(explicit_steps, list) and explicit_steps:
        step_sources = list(explicit_steps)
        content_kind = "structured"
    elif raw_message.strip():
        step_sources = parse_message_steps(raw_message)
        stripped = raw_message.strip()
        if stripped.startswith("{") or stripped.startswith("["):
            content_kind = "json"
        elif any(d in stripped for d in (",", "\t", "，", ";", "；")):
            content_kind = "csv"
        else:
            content_kind = "text"
    else:
        content_kind = "structured"

    step_errors: list[str] = []
    steps: list[dict[str, Any]] = []
    for index, raw in enumerate(step_sources):
        try:
            step = _normalize_step(raw, index, payload)
        except ValueError as exc:
            step_errors.append(str(exc))
            continue
        # 表头未给桥段/载荷级别时，用步骤自带值补齐。
        if not segment and step["segment"]:
            segment = step["segment"]
        if not load_level and step["load_level"]:
            load_level = step["load_level"]
        steps.append(step)

    # 报文内容指纹：优先使用原始报文；纯结构化提交则用规范化业务报文。
    if raw_message.strip():
        content = raw_message
    else:
        canonical = {
            "试验编号": test_no,
            "桥段": segment,
            "载荷级别": load_level,
            "加载步骤": [
                {"加载步骤": s["step_no"], "参考挠度": s["deflection_text"],
                 "单位": s["unit"], "桥段": s["segment"], "载荷级别": s["load_level"]}
                for s in steps
            ],
            "应有加载步": expected,
        }
        content = json.dumps(canonical, ensure_ascii=False, sort_keys=True)
        content_kind = "structured-json"

    return {
        "test_no": test_no,
        "segment": segment,
        "load_level": load_level,
        "filename": filename,
        "remark": remark,
        "content": content,
        "content_sha256": hashlib.sha256(content.encode("utf-8")).hexdigest(),
        "content_kind": content_kind,
        "steps": steps,
        "step_errors": step_errors,
        "expected": expected,
    }


def find_missing_steps(steps: list[dict[str, Any]], expected: list[str]) -> list[str]:
    """返回缺失加载步的可读标签；空列表表示序列完整。"""
    present_orders = {s["order"] for s in steps}
    present_labels = {s["step_no"] for s in steps}
    missing: list[str] = []
    if expected:
        for label in expected:
            if label in present_labels or step_order(label) in present_orders:
                continue
            missing.append(label)
        if missing:
            return missing
    if not steps:
        return ["全部加载步骤"]
    low, high = min(present_orders), max(present_orders)
    for order in range(low, high + 1):
        if order not in present_orders:
            missing.append(f"第{order}加载步")
    return missing


# ---------------------------------------------------------------------------
# 持久化
# ---------------------------------------------------------------------------
SCHEMA = """
CREATE TABLE IF NOT EXISTS baseline_imports (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    import_no TEXT NOT NULL UNIQUE,
    test_no TEXT NOT NULL,
    segment TEXT NOT NULL DEFAULT '',
    load_level TEXT NOT NULL DEFAULT '',
    filename TEXT NOT NULL DEFAULT '',
    content TEXT NOT NULL,
    content_sha256 TEXT NOT NULL,
    content_kind TEXT NOT NULL DEFAULT 'structured',
    status TEXT NOT NULL,
    round_no INTEGER,
    source TEXT NOT NULL DEFAULT 'file_import',
    failure_reason TEXT,
    missing_steps TEXT,
    checked_steps TEXT,
    step_count INTEGER NOT NULL DEFAULT 0,
    reused INTEGER NOT NULL DEFAULT 0,
    remark TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    created_ts REAL NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_baseline_import_test_content
    ON baseline_imports(test_no, content_sha256);
CREATE INDEX IF NOT EXISTS ix_baseline_import_test
    ON baseline_imports(test_no, status, round_no);

CREATE TABLE IF NOT EXISTS baseline_round_steps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    import_id INTEGER NOT NULL,
    test_no TEXT NOT NULL,
    round_no INTEGER NOT NULL,
    step_no TEXT NOT NULL,
    step_order INTEGER NOT NULL,
    deflection_mm REAL NOT NULL,
    unit TEXT NOT NULL DEFAULT 'mm',
    segment TEXT NOT NULL DEFAULT '',
    load_level TEXT NOT NULL DEFAULT '',
    raw TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS ix_round_steps_import ON baseline_round_steps(import_id);

CREATE TABLE IF NOT EXISTS baseline_step_records (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    test_no TEXT NOT NULL,
    step_no TEXT NOT NULL,
    segment TEXT NOT NULL DEFAULT '',
    load_level TEXT NOT NULL DEFAULT '',
    deflection_mm REAL NOT NULL,
    unit TEXT NOT NULL DEFAULT 'mm',
    updated_import_id INTEGER,
    updated_round_no INTEGER,
    updated_at TEXT NOT NULL,
    UNIQUE(test_no, step_no)
);

CREATE TABLE IF NOT EXISTS evaluation_applications (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    application_no TEXT NOT NULL UNIQUE,
    evaluator TEXT NOT NULL DEFAULT '',
    test_no TEXT NOT NULL,
    segment TEXT NOT NULL DEFAULT '',
    load_level TEXT NOT NULL DEFAULT '',
    import_id INTEGER,
    round_no INTEGER,
    threshold_module_id INTEGER,
    threshold_name TEXT NOT NULL DEFAULT '',
    proposed_limit_raw TEXT,
    proposed_limit_mm REAL,
    sheet TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT '已建立',
    consumed INTEGER NOT NULL DEFAULT 0,
    review_required INTEGER NOT NULL DEFAULT 0,
    remark TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    created_ts REAL NOT NULL,
    consumed_at TEXT
);
CREATE INDEX IF NOT EXISTS ix_eval_test ON evaluation_applications(test_no, status);
CREATE INDEX IF NOT EXISTS ix_eval_threshold ON evaluation_applications(threshold_module_id);

CREATE TABLE IF NOT EXISTS limit_issuances (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    issuance_no TEXT NOT NULL UNIQUE,
    application_id INTEGER NOT NULL UNIQUE,
    application_no TEXT NOT NULL,
    threshold_module_id INTEGER,
    threshold_name TEXT NOT NULL DEFAULT '',
    segment TEXT NOT NULL DEFAULT '',
    test_no TEXT NOT NULL,
    baseline_import_id INTEGER NOT NULL,
    round_no INTEGER NOT NULL,
    content_sha256 TEXT NOT NULL,
    limit_mm REAL NOT NULL,
    limit_text TEXT NOT NULL,
    limit_basis TEXT NOT NULL DEFAULT '评估单登记位移上限',
    basis_snapshot TEXT NOT NULL DEFAULT '[]',
    approver TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT '已签发',
    issued_at TEXT NOT NULL,
    issued_ts REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_issuance_threshold ON limit_issuances(threshold_module_id);
CREATE INDEX IF NOT EXISTS ix_issuance_test ON limit_issuances(test_no);

CREATE TABLE IF NOT EXISTS baseline_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    created_ts REAL NOT NULL,
    kind TEXT NOT NULL,
    test_no TEXT NOT NULL DEFAULT '',
    ref_type TEXT NOT NULL DEFAULT '',
    ref_id TEXT NOT NULL DEFAULT '',
    detail TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS ix_events_test ON baseline_events(test_no, id);
"""


@contextmanager
def database():
    path = Path(os.environ.get("BASELINE_DB", DEFAULT_DB))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        conn.executescript(SCHEMA)
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _now() -> tuple[str, float]:
    ts = time.time()
    return datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S"), ts


def _event(conn: sqlite3.Connection, kind: str, *, test_no: str = "",
           ref_type: str = "", ref_id: Any = "", detail: Mapping[str, Any] | None = None) -> None:
    created_at, ts = _now()
    conn.execute(
        "INSERT INTO baseline_events(created_at, created_ts, kind, test_no, ref_type, ref_id, detail)"
        " VALUES (?,?,?,?,?,?,?)",
        (created_at, ts, kind, test_no, ref_type, str(ref_id),
         json.dumps(detail or {}, ensure_ascii=False)),
    )


def _step_public(row: sqlite3.Row | Mapping[str, Any]) -> dict[str, Any]:
    if isinstance(row, sqlite3.Row):
        return {
            "加载步骤": row["step_no"],
            "step_no": row["step_no"],
            "step_order": row["step_order"],
            "参考挠度": _display_number(row["deflection_mm"]),
            "deflection_mm": row["deflection_mm"],
            "单位": row["unit"],
            "桥段": row["segment"],
            "载荷级别": row["load_level"],
        }
    return dict(row)


def _round_steps(conn: sqlite3.Connection, import_id: int) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM baseline_round_steps WHERE import_id=? ORDER BY step_order, id",
        (import_id,),
    ).fetchall()
    return [_step_public(row) for row in rows]


def _import_public(row: sqlite3.Row, steps: list[dict[str, Any]] | None = None,
                   *, reused: bool = False) -> dict[str, Any]:
    checked = json.loads(row["checked_steps"] or "[]")
    result = {
        "id": row["id"],
        "import_id": row["id"],
        "import_no": row["import_no"],
        "试验编号": row["test_no"],
        "test_no": row["test_no"],
        "桥段": row["segment"],
        "segment": row["segment"],
        "载荷级别": row["load_level"],
        "load_level": row["load_level"],
        "文件名称": row["filename"],
        "filename": row["filename"],
        "报文内容": row["content"],
        "content": row["content"],
        "content_sha256": row["content_sha256"],
        "content_kind": row["content_kind"],
        "status": row["status"],
        "round_no": row["round_no"],
        "round": row["round_no"],
        "source": row["source"],
        "failure_reason": row["failure_reason"],
        "失败原因": row["failure_reason"],
        "missing_steps": json.loads(row["missing_steps"] or "[]"),
        "缺失加载步": json.loads(row["missing_steps"] or "[]"),
        "step_count": row["step_count"],
        "步骤数": row["step_count"],
        "steps": steps if steps is not None else checked,
        "已检步骤": checked,
        "reused": bool(row["reused"]) or reused,
        "created_at": row["created_at"],
        "备注说明": row["remark"],
    }
    return result


# ---------------------------------------------------------------------------
# 导入主流程
# ---------------------------------------------------------------------------
def _binding_from_prior(conn: sqlite3.Connection, test_no: str) -> tuple[str, str, tuple[str, int] | None]:
    """汇总该试验已登记的桥段/载荷级别绑定（文件导入记录 + 逐步台账）。

    返回 (桥段, 载荷级别, 绑定来源引用 (kind, id))。一个试验的加载步只能
    对应同一组桥段与载荷级别，别段同名步据此被拒绝。
    """
    segment = load_level = ""
    ref: tuple[str, int] | None = None

    def _consider(seg: str, level: str, kind: str, row_id: int) -> None:
        nonlocal segment, load_level, ref
        if not segment and seg:
            segment = seg
            ref = ref or (kind, row_id)
        if not load_level and level:
            load_level = level
            ref = ref or (kind, row_id)

    for row in conn.execute(
        "SELECT segment, load_level, id FROM baseline_imports WHERE test_no=? ORDER BY id",
        (test_no,),
    ).fetchall():
        _consider(row["segment"] or "", row["load_level"] or "", "import", row["id"])
    for row in conn.execute(
        "SELECT segment, load_level, id FROM baseline_step_records WHERE test_no=? ORDER BY id",
        (test_no,),
    ).fetchall():
        _consider(row["segment"] or "", row["load_level"] or "", "step", row["id"])
    return segment, load_level, ref


def _binding_ref_text(ref: tuple[str, int] | None) -> str:
    if not ref:
        return "已有登记"
    kind, row_id = ref
    return f"{'导入记录' if kind == 'import' else '挠度台账记录'} #{row_id}"


def import_baseline(data: Mapping[str, Any] | BaseModel) -> dict[str, Any]:
    """导入（或幂等复用）一个静载试验基准文件/报文。

    成功返回基准轮次字典；校验失败时持久化失败记录并抛出
    ``fastapi.HTTPException``（422 数据/缺步，409 桥段载荷冲突）。
    """
    plan = prepare_import(_as_dict(data))
    test_no = plan["test_no"]
    if not test_no:
        raise HTTPException(status_code=422, detail="导入失败：缺少试验编号，无法登记静载试验基准")

    with database() as conn:
        existing = conn.execute(
            "SELECT * FROM baseline_imports WHERE test_no=? AND content_sha256=?",
            (test_no, plan["content_sha256"]),
        ).fetchone()
        if existing is not None:
            if existing["status"] == "有效":
                steps = _round_steps(conn, existing["id"])
                result = _import_public(existing, steps, reused=True)
                result["message"] = (
                    f"试验编号「{test_no}」第 {existing['round_no']} 轮成功基准已以相同试验编号和报文内容送达，"
                    f"复用原结果（导入记录 #{existing['id']}，未重复入库）"
                )
                _event(conn, "基准重复送达复用", test_no=test_no, ref_type="import",
                       ref_id=existing["id"], detail={"round_no": existing["round_no"], "reused": True})
                return result
            raise HTTPException(
                status_code=422,
                detail=(
                    f"相同报文的导入此前已被拒绝（导入记录 #{existing['id']}）："
                    f"{existing['failure_reason']}。请补传完整/更正后的基准文件。"
                ),
            )

        errors: list[str] = list(plan["step_errors"])
        conflicts: list[str] = []

        # 重复步骤
        seen: set[str] = set()
        for step in plan["steps"]:
            if step["step_no"] in seen:
                errors.append(f"加载步「{step['step_no']}」在同一报文中重复登记")
            seen.add(step["step_no"])

        header_segment, header_level = plan["segment"], plan["load_level"]
        # 步骤与表头的桥段/载荷级别一致性
        for step in plan["steps"]:
            if header_segment and step["segment"] and step["segment"] != header_segment:
                conflicts.append(
                    f"加载步「{step['step_no']}」携带桥段「{step['segment']}」，"
                    f"与试验「{test_no}」对应桥段「{header_segment}」不一致"
                )
            if header_level and step["load_level"] and step["load_level"] != header_level:
                conflicts.append(
                    f"加载步「{step['step_no']}」携带载荷级别「{step['load_level']}」，"
                    f"与试验「{test_no}」对应载荷级别「{header_level}」不一致"
                )
        step_segments = {s["segment"] for s in plan["steps"] if s["segment"]}
        step_levels = {s["load_level"] for s in plan["steps"] if s["load_level"]}
        if len(step_segments) > 1:
            conflicts.append(f"同一试验报文中出现多个桥段：{sorted(step_segments)}，一个加载步只能对应一个桥段")
        if len(step_levels) > 1:
            conflicts.append(f"同一试验报文中出现多个载荷级别：{sorted(step_levels)}，一个加载步只能对应一个载荷级别")

        # 与该试验历史登记的桥段/载荷级别绑定一致性（别段同名加载步拒绝）
        bound_segment, bound_level, bound_ref = _binding_from_prior(conn, test_no)
        resolved_segment = header_segment or (next(iter(step_segments)) if step_segments else bound_segment)
        resolved_level = header_level or (next(iter(step_levels)) if step_levels else bound_level)
        if bound_segment and resolved_segment and resolved_segment != bound_segment:
            conflicts.append(
                f"试验编号「{test_no}」已对应桥段「{bound_segment}」"
                f"（见{_binding_ref_text(bound_ref)}），"
                f"本次加载步数据属于桥段「{resolved_segment}」；别段同名加载步必须拒绝，"
                f"请使用对应桥段的试验编号登记"
            )
        if bound_level and resolved_level and resolved_level != bound_level:
            conflicts.append(
                f"试验编号「{test_no}」已对应载荷级别「{bound_level}」"
                f"（见{_binding_ref_text(bound_ref)}），"
                f"本次数据属于载荷级别「{resolved_level}」；载荷级别不匹配的加载步必须拒绝"
            )

        missing = find_missing_steps(plan["steps"], plan["expected"]) if plan["steps"] else ["全部加载步骤"]
        if missing and plan["steps"]:
            present_labels = "、".join(s["step_no"] for s in sorted(plan["steps"], key=lambda s: s["order"]))
            errors.append(
                f"导入文件缺失中间加载步：{'、'.join(missing)}"
                f"（已检步骤：{present_labels}）；缺步试验不能作为有效基准，请补传完整文件"
            )
        if not plan["steps"] and not plan["step_errors"]:
            errors.append("报文中未解析到任何加载步参考挠度数据")

        checked_snapshot = [
            {
                "加载步骤": s["step_no"], "step_no": s["step_no"],
                "参考挠度": _display_number(s["deflection"]),
                "deflection_mm": s["deflection"], "单位": s["unit"],
                "桥段": s["segment"], "载荷级别": s["load_level"],
            }
            for s in plan["steps"]
        ]
        created_at, ts = _now()
        seq = conn.execute("SELECT COUNT(*) AS c FROM baseline_imports").fetchone()["c"] + 1
        import_no = f"IMP-{seq:05d}"

        if errors or conflicts:
            reason_parts = conflicts + errors
            reason = "；".join(reason_parts)
            conn.execute(
                "INSERT INTO baseline_imports(import_no,test_no,segment,load_level,filename,content,"
                "content_sha256,content_kind,status,failure_reason,missing_steps,checked_steps,"
                "step_count,reused,remark,created_at,created_ts)"
                " VALUES (?,?,?,?,?,?,?,?, '失败',?,?,?,?,0,?,?,?)",
                (import_no, test_no, resolved_segment, resolved_level, plan["filename"],
                 plan["content"], plan["content_sha256"], plan["content_kind"], reason,
                 json.dumps(missing, ensure_ascii=False),
                 json.dumps(checked_snapshot, ensure_ascii=False), len(plan["steps"]),
                 plan["remark"], created_at, ts),
            )
            failed_id = conn.execute("SELECT last_insert_rowid() AS id").fetchone()["id"]
            _event(conn, "基准导入被拒绝", test_no=test_no, ref_type="import", ref_id=failed_id,
                   detail={"reason": reason, "missing": missing, "step_count": len(plan["steps"])})
            conn.commit()  # 失败记录必须保留，即使随后抛出异常
            status_code = 409 if conflicts else 422
            raise HTTPException(
                status_code=status_code,
                detail=f"静载试验基准导入被拒绝（失败记录 #{failed_id} 已保留文件与已检数据）：{reason}",
            )

        # 有效基准：分配本轮次号并写入不可变步骤快照
        round_no = conn.execute(
            "SELECT COALESCE(MAX(round_no),0)+1 AS r FROM baseline_imports "
            "WHERE test_no=? AND status='有效'",
            (test_no,),
        ).fetchone()["r"]
        conn.execute(
            "INSERT INTO baseline_imports(import_no,test_no,segment,load_level,filename,content,"
            "content_sha256,content_kind,status,round_no,source,failure_reason,missing_steps,"
            "checked_steps,step_count,reused,remark,created_at,created_ts)"
            " VALUES (?,?,?,?,?,?,?,?, '有效',?, 'file_import',NULL,'[]',?,?,0,?,?,?)",
            (import_no, test_no, resolved_segment, resolved_level, plan["filename"],
             plan["content"], plan["content_sha256"], plan["content_kind"], round_no,
             json.dumps(checked_snapshot, ensure_ascii=False), len(plan["steps"]),
             plan["remark"], created_at, ts),
        )
        import_id = conn.execute("SELECT last_insert_rowid() AS id").fetchone()["id"]
        for step in plan["steps"]:
            conn.execute(
                "INSERT INTO baseline_round_steps(import_id,test_no,round_no,step_no,step_order,"
                "deflection_mm,unit,segment,load_level,raw) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (import_id, test_no, round_no, step["step_no"], step["order"], step["deflection"],
                 step["unit"], step["segment"] or resolved_segment,
                 step["load_level"] or resolved_level,
                 json.dumps(step["raw"], ensure_ascii=False)),
            )
            conn.execute(
                "INSERT INTO baseline_step_records(test_no,step_no,segment,load_level,"
                "deflection_mm,unit,updated_import_id,updated_round_no,updated_at)"
                " VALUES (?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(test_no,step_no) DO UPDATE SET segment=excluded.segment,"
                "load_level=excluded.load_level,deflection_mm=excluded.deflection_mm,"
                "unit=excluded.unit,updated_import_id=excluded.updated_import_id,"
                "updated_round_no=excluded.updated_round_no,updated_at=excluded.updated_at",
                (test_no, step["step_no"], step["segment"] or resolved_segment,
                 step["load_level"] or resolved_level, step["deflection"], step["unit"],
                 import_id, round_no, created_at),
            )
        _event(conn, "基准轮次入库", test_no=test_no, ref_type="import", ref_id=import_id,
               detail={"round_no": round_no, "step_count": len(plan["steps"]),
                       "sha256": plan["content_sha256"]})

        # 补测/更正影响：此前已批准、引用更早轮次的评估申请需要复核
        notices = _flag_supplements(conn, test_no, import_id, round_no)
        row = conn.execute("SELECT * FROM baseline_imports WHERE id=?", (import_id,)).fetchone()
        result = _import_public(row, _round_steps(conn, import_id), reused=False)
        result["message"] = (
            f"静载试验基准「{test_no}」第 {round_no} 轮入库成功，"
            f"按加载步骤登记参考挠度 {len(plan['steps'])} 步"
            + (f"；检测到 {len(notices)} 份已选 F4 类基准的评估申请发生补测，回执需提示复核" if notices else "")
        )
        result["notices"] = notices
        return result


def _flag_supplements(conn: sqlite3.Connection, test_no: str, import_id: int,
                       round_no: int) -> list[dict[str, Any]]:
    apps = conn.execute(
        "SELECT * FROM evaluation_applications WHERE test_no=? AND consumed=1 AND COALESCE(round_no,0)<?",
        (test_no, round_no),
    ).fetchall()
    notices: list[dict[str, Any]] = []
    for app in apps:
        conn.execute(
            "UPDATE evaluation_applications SET review_required=1 WHERE id=?", (app["id"],)
        )
        _event(conn, "选择基准后发生补测", test_no=test_no, ref_type="evaluation",
               ref_id=app["id"],
               detail={"application_no": app["application_no"], "selected_round": app["round_no"],
                       "new_import_id": import_id, "new_round": round_no})
        receipt = build_receipt(conn, app)
        notices.append({
            "application_id": app["id"],
            "application_no": app["application_no"],
            "receipt_state": receipt["receipt_state"],
            "receipt_message": receipt["message"],
        })
    return notices


# ---------------------------------------------------------------------------
# 查询：导入记录 / 轮次 / 步骤台账
# ---------------------------------------------------------------------------
def get_import(import_id: int) -> dict[str, Any]:
    with database() as conn:
        row = conn.execute("SELECT * FROM baseline_imports WHERE id=?", (import_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"基准导入记录 {import_id} 不存在")
        steps = _round_steps(conn, import_id) if row["status"] == "有效" else None
        result = _import_public(row, steps)
        result["message"] = "导入记录详情" if row["status"] == "有效" else (
            f"该导入未成为有效基准，原失败原因：{row['failure_reason']}"
        )
        return result


def list_imports(test_no: str | None = None, status: str | None = None,
                 limit: int = 100) -> list[dict[str, Any]]:
    sql = "SELECT * FROM baseline_imports WHERE 1=1"
    params: list[Any] = []
    if test_no:
        sql += " AND test_no=?"
        params.append(test_no)
    if status:
        sql += " AND status=?"
        params.append(status)
    sql += " ORDER BY id DESC LIMIT ?"
    params.append(min(max(limit, 1), 500))
    with database() as conn:
        rows = conn.execute(sql, params).fetchall()
        return [_import_public(row) for row in rows]


def list_failures(test_no: str | None = None) -> list[dict[str, Any]]:
    return list_imports(test_no=test_no, status="失败")


def list_rounds(test_no: str | None = None) -> list[dict[str, Any]]:
    sql = "SELECT * FROM baseline_imports WHERE status='有效'"
    params: list[Any] = []
    if test_no:
        sql += " AND test_no=?"
        params.append(test_no)
    sql += " ORDER BY test_no, round_no"
    with database() as conn:
        rows = conn.execute(sql, params).fetchall()
        return [_import_public(row, _round_steps(conn, row["id"])) for row in rows]


def get_round(import_id: int) -> dict[str, Any]:
    result = get_import(import_id)
    if result["status"] != "有效":
        raise HTTPException(status_code=409, detail=f"导入记录 #{import_id} 是失败记录，不是有效基准轮次")
    return result


def register_step(data: Mapping[str, Any] | BaseModel) -> dict[str, Any]:
    """按试验编号 + 加载步骤登记单条参考挠度（评估员逐步登记入口）。

    同样执行桥段/载荷级别对应校验；更正已登记步骤会更新当前台账，
    但不会改写已签发限值所固化的历史轮次快照。
    """
    payload = _as_dict(data)
    test_no = str(_pick(payload, "test_no", default="") or "").strip()
    step_no = str(_pick(payload, "step_no", default="") or "").strip()
    if not test_no:
        raise HTTPException(422, "登记失败：缺少试验编号")
    if not step_no:
        raise HTTPException(422, "登记失败：缺少加载步骤")
    try:
        deflection = parse_deflection(_pick(payload, "deflection", default=None))
    except ValueError as exc:
        raise HTTPException(422, f"登记失败：{exc}") from exc
    segment = str(_pick(payload, "segment", default="") or "").strip()
    load_level = str(_pick(payload, "load_level", default="") or "").strip()
    unit = str(_pick(payload, "unit", default="mm") or "mm").strip()
    created_at, ts = _now()

    with database() as conn:
        bound_segment, bound_level, bound_row = _binding_from_prior(conn, test_no)
        if bound_segment and segment and segment != bound_segment:
            raise HTTPException(
                409,
                f"加载步「{step_no}」属于桥段「{segment}」，与试验「{test_no}」对应桥段"
                f"「{bound_segment}」不一致；别段同名加载步必须拒绝",
            )
        if bound_level and load_level and load_level != bound_level:
            raise HTTPException(
                409,
                f"加载步「{step_no}」属于载荷级别「{load_level}」，与试验「{test_no}」对应"
                f"载荷级别「{bound_level}」不一致；载荷级别不匹配的加载步必须拒绝",
            )
        effective_segment = segment or bound_segment
        effective_level = load_level or bound_level
        prior = conn.execute(
            "SELECT id, updated_round_no FROM baseline_step_records WHERE test_no=? AND step_no=?",
            (test_no, step_no),
        ).fetchone()
        conn.execute(
            "INSERT INTO baseline_step_records(test_no,step_no,segment,load_level,"
            "deflection_mm,unit,updated_import_id,updated_round_no,updated_at)"
            " VALUES (?,?,?,?,?,?,NULL,NULL,?) "
            "ON CONFLICT(test_no,step_no) DO UPDATE SET segment=excluded.segment,"
            "load_level=excluded.load_level,deflection_mm=excluded.deflection_mm,"
            "unit=excluded.unit,updated_at=excluded.updated_at",
            (test_no, step_no, effective_segment, effective_level, deflection, unit, created_at),
        )
        rec_row = conn.execute(
            "SELECT id FROM baseline_step_records WHERE test_no=? AND step_no=?",
            (test_no, step_no),
        ).fetchone()
        rec_id = rec_row["id"]
        _event(conn, "登记参考挠度", test_no=test_no, ref_type="step", ref_id=f"{test_no}/{step_no}",
               detail={"step_no": step_no, "deflection_mm": deflection,
                       "corrected": prior is not None})
        return {
            "ok": True,
            "id": rec_id,
            "试验编号": test_no,
            "test_no": test_no,
            "加载步骤": step_no,
            "step_no": step_no,
            "参考挠度": _display_number(deflection),
            "deflection_mm": deflection,
            "单位": unit,
            "桥段": effective_segment,
            "segment": effective_segment,
            "载荷级别": effective_level,
            "load_level": effective_level,
            "updated_at": created_at,
            "message": f"试验「{test_no}」加载步「{step_no}」参考挠度已登记为 {_display_number(deflection)} {unit}",
        }


def list_step_records(test_no: str | None = None, step_no: str | None = None) -> list[dict[str, Any]]:
    sql = "SELECT * FROM baseline_step_records WHERE 1=1"
    params: list[Any] = []
    if test_no:
        sql += " AND test_no=?"
        params.append(test_no)
    if step_no:
        sql += " AND step_no=?"
        params.append(step_no)
    sql += " ORDER BY test_no, id"
    with database() as conn:
        rows = conn.execute(sql, params).fetchall()
        return [
            {
                "id": r["id"], "试验编号": r["test_no"], "test_no": r["test_no"],
                "加载步骤": r["step_no"], "step_no": r["step_no"],
                "参考挠度": _display_number(r["deflection_mm"]),
                "deflection_mm": r["deflection_mm"], "单位": r["unit"],
                "桥段": r["segment"], "segment": r["segment"],
                "载荷级别": r["load_level"], "load_level": r["load_level"],
                "updated_at": r["updated_at"],
            }
            for r in rows
        ]


# ---------------------------------------------------------------------------
# 载荷基准评估单（评估申请）
# ---------------------------------------------------------------------------
def _find_threshold_entry(threshold_id: Any = None, threshold_name: str = "") -> dict[str, Any] | None:
    rows = store.rows("threshold_cfg")
    if threshold_id not in (None, ""):
        try:
            tid = int(threshold_id)
        except (TypeError, ValueError):
            tid = None
        if tid is not None:
            found = next((r for r in rows if int(r.get("id", 0)) == tid), None)
            if found:
                return found
        # 也可能传的是登记编号/方案名称
        found = next((r for r in rows if str(r.get("登记编号", "")) == str(threshold_id)
                      or str(r.get("方案名称", "")) == str(threshold_id)), None)
        if found:
            return found
    if threshold_name:
        return next((r for r in rows
                     if str(r.get("方案名称", "")) == threshold_name
                     or str(r.get("登记编号", "")) == threshold_name), None)
    return None


def _application_public(row: sqlite3.Row, conn: sqlite3.Connection | None = None) -> dict[str, Any]:
    sheet = json.loads(row["sheet"] or "{}")
    data = {
        "id": row["id"],
        "application_id": row["id"],
        "评估申请编号": row["application_no"],
        "application_no": row["application_no"],
        "评估员": row["evaluator"],
        "evaluator": row["evaluator"],
        "试验编号": row["test_no"],
        "test_no": row["test_no"],
        "桥段": row["segment"],
        "segment": row["segment"],
        "载荷级别": row["load_level"],
        "load_level": row["load_level"],
        "基准导入id": row["import_id"],
        "baseline_import_id": row["import_id"],
        "基准轮次": row["round_no"],
        "round_no": row["round_no"],
        "阈值方案id": row["threshold_module_id"],
        "threshold_module_id": row["threshold_module_id"],
        "阈值方案名称": row["threshold_name"],
        "threshold_name": row["threshold_name"],
        "拟定位移上限": row["proposed_limit_raw"],
        "proposed_limit_raw": row["proposed_limit_raw"],
        "proposed_limit_mm": row["proposed_limit_mm"],
        "评估单": sheet,
        "sheet": sheet,
        "steps": sheet.get("steps", []),
        "status": row["status"],
        "consumed": bool(row["consumed"]),
        "review_required": bool(row["review_required"]),
        "remark": row["remark"],
        "created_at": row["created_at"],
        "consumed_at": row["consumed_at"],
    }
    if conn is not None:
        data["receipt"] = build_receipt(conn, row)
    return data


def create_evaluation(data: Mapping[str, Any] | BaseModel) -> dict[str, Any]:
    """评估员建立“载荷基准评估单/评估申请”，选定某一有效基准轮次并关联阈值方案。"""
    payload = _as_dict(data)
    test_no = str(_pick(payload, "test_no", default="") or "").strip()
    if not test_no:
        raise HTTPException(422, "建立评估申请失败：缺少试验编号（如 F4）")
    evaluator = str(_pick(payload, "evaluator", default="") or "").strip()
    remark = str(_pick(payload, "remark", default="") or "").strip()
    application_no = str(_pick(payload, "application_no", default="") or "").strip()

    limit_raw = _pick(payload, "limit", default=None)
    proposed_limit_mm: float | None = None
    if limit_raw not in (None, ""):
        try:
            proposed_limit_mm = parse_deflection(limit_raw)
        except ValueError as exc:
            raise HTTPException(422, f"评估单位移上限无效：{exc}") from exc

    threshold_id = _pick(payload, "threshold_id", default=None)
    threshold_name = str(_pick(payload, "threshold_name", default="") or "").strip()
    threshold_entry = _find_threshold_entry(threshold_id, threshold_name)
    if threshold_entry is not None:
        threshold_module_id = int(threshold_entry["id"])
        threshold_name = threshold_name or str(threshold_entry.get("方案名称", ""))
    elif threshold_id not in (None, "") and str(threshold_id).isdigit():
        raise HTTPException(404, f"关联的阈值方案 {threshold_id} 不存在")
    else:
        threshold_module_id = None

    # 选定基准轮次：显式 import_id/round_no，否则取该试验最新有效轮次
    wanted_import = _pick(payload, "baseline_import_id", default=None) \
        or _pick(payload, "import_id", default=None) or _pick(payload, "round_id", default=None)
    wanted_round = _pick(payload, "round_no", default=None)
    with database() as conn:
        if wanted_import not in (None, ""):
            try:
                round_row = conn.execute(
                    "SELECT * FROM baseline_imports WHERE id=? AND status='有效' AND test_no=?",
                    (int(wanted_import), test_no),
                ).fetchone()
            except (TypeError, ValueError):
                round_row = None
            if round_row is None:
                raise HTTPException(404, f"试验「{test_no}」的有效基准轮次导入 #{wanted_import} 不存在")
        elif wanted_round not in (None, ""):
            round_row = conn.execute(
                "SELECT * FROM baseline_imports WHERE test_no=? AND status='有效' AND round_no=?",
                (test_no, int(wanted_round)),
            ).fetchone()
            if round_row is None:
                raise HTTPException(404, f"试验「{test_no}」第 {wanted_round} 轮有效基准不存在")
        else:
            round_row = conn.execute(
                "SELECT * FROM baseline_imports WHERE test_no=? AND status='有效' "
                "ORDER BY round_no DESC LIMIT 1",
                (test_no,),
            ).fetchone()
        if round_row is None:
            raise HTTPException(422, f"试验「{test_no}」尚无有效基准轮次，不能建立载荷基准评估单；请先导入完整基准文件")

        steps = _round_steps(conn, round_row["id"])
        if not steps:
            raise HTTPException(422, f"基准轮次 #{round_row['id']} 没有任何加载步数据，不能作为评估依据")
        missing = find_missing_steps(
            [{"step_no": s["加载步骤"], "order": s["step_order"]} for s in steps],
            [],
        )
        if missing:
            raise HTTPException(422, f"基准轮次 #{round_row['id']} 序列不完整，缺少 {'、'.join(missing)}，不能建立评估单")

        sheet = {
            "单据类型": "载荷基准评估单",
            "试验编号": test_no,
            "桥段": round_row["segment"],
            "载荷级别": round_row["load_level"],
            "基准导入id": round_row["id"],
            "基准轮次": round_row["round_no"],
            "内容指纹": round_row["content_sha256"],
            "steps": steps,
            "参考挠度": steps,
            "完整性": "完整",
        }
        created_at, ts = _now()
        if not application_no:
            seq = conn.execute("SELECT COUNT(*) AS c FROM evaluation_applications").fetchone()["c"] + 1
            application_no = f"EVAL-{seq:04d}"
        conn.execute(
            "INSERT INTO evaluation_applications(application_no,evaluator,test_no,segment,load_level,"
            "import_id,round_no,threshold_module_id,threshold_name,proposed_limit_raw,"
            "proposed_limit_mm,sheet,status,consumed,review_required,remark,created_at,created_ts)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,'已建立',0,0,?,?,?)",
            (application_no, evaluator, test_no, round_row["segment"], round_row["load_level"],
             round_row["id"], round_row["round_no"], threshold_module_id, threshold_name,
             None if limit_raw is None else str(limit_raw), proposed_limit_mm,
             json.dumps(sheet, ensure_ascii=False), remark, created_at, ts),
        )
        app_id = conn.execute("SELECT last_insert_rowid() AS id").fetchone()["id"]
        _event(conn, "建立载荷基准评估单", test_no=test_no, ref_type="evaluation", ref_id=app_id,
               detail={"application_no": application_no, "round_no": round_row["round_no"],
                       "threshold_module_id": threshold_module_id})
        app_row = conn.execute("SELECT * FROM evaluation_applications WHERE id=?", (app_id,)).fetchone()
        result = _application_public(app_row, conn)

    # 把评估单关联回阈值方案记录，供阈值审批接口按“本次已关联的评估申请”取用
    if threshold_entry is not None:
        with store.edit("threshold_cfg"):
            target = store.find("threshold_cfg", threshold_module_id)
            if target is not None:
                target["评估申请编号"] = application_no
                target["评估单编号"] = application_no
                target["载荷基准评估单"] = application_no
                target["基准试验编号"] = test_no
                target["基准轮次"] = round_row["round_no"]
                target["基准导入id"] = round_row["id"]
                target["基准内容指纹"] = round_row["content_sha256"]
                if proposed_limit_mm is not None:
                    target["评估拟定位移上限"] = _display_number(proposed_limit_mm)
    result["message"] = (
        f"载荷基准评估单 {application_no} 已建立：选定试验「{test_no}」第 {round_row['round_no']} 轮基准"
        f"（导入 #{round_row['id']}，{len(steps)} 个完整加载步）"
        + (f"，已关联阈值方案 #{threshold_module_id}" if threshold_module_id else "，尚未关联阈值方案")
    )
    return result


def get_evaluation(eval_id: int) -> dict[str, Any]:
    with database() as conn:
        row = conn.execute("SELECT * FROM evaluation_applications WHERE id=?", (eval_id,)).fetchone()
        if row is None:
            raise HTTPException(404, f"载荷基准评估单 {eval_id} 不存在")
        return _application_public(row, conn)


def list_evaluations(test_no: str | None = None, status: str | None = None) -> list[dict[str, Any]]:
    sql = "SELECT * FROM evaluation_applications WHERE 1=1"
    params: list[Any] = []
    if test_no:
        sql += " AND test_no=?"
        params.append(test_no)
    if status:
        sql += " AND status=?"
        params.append(status)
    sql += " ORDER BY id DESC"
    with database() as conn:
        rows = conn.execute(sql, params).fetchall()
        return [_application_public(row, conn) for row in rows]


def find_application_for_threshold_entry(entry: Mapping[str, Any],
                                         context: Mapping[str, Any] | None = None) -> dict[str, Any] | None:
    context = context or {}
    # 本次动作上下文显式指定的评估申请优先；其次才是阈值记录上已关联的编号。
    refs = [
        context.get("评估申请编号"), context.get("评估单编号"), context.get("evaluation_no"),
        context.get("application_no"),
        entry.get("评估申请编号"), entry.get("评估单编号"), entry.get("载荷基准评估单"),
    ]
    eval_id_ref = context.get("评估单id") or context.get("evaluation_id") or context.get("application_id")
    with database() as conn:
        for ref in refs:
            if ref in (None, ""):
                continue
            row = conn.execute(
                "SELECT * FROM evaluation_applications WHERE application_no=?", (str(ref),)
            ).fetchone()
            if row:
                return _application_public(row, conn)
        if eval_id_ref not in (None, ""):
            try:
                row = conn.execute(
                    "SELECT * FROM evaluation_applications WHERE id=?", (int(eval_id_ref),)
                ).fetchone()
                if row:
                    return _application_public(row, conn)
            except (TypeError, ValueError):
                pass
        tid = entry.get("id")
        if tid is not None:
            row = conn.execute(
                "SELECT * FROM evaluation_applications WHERE threshold_module_id=? "
                "ORDER BY id DESC LIMIT 1", (int(tid),)
            ).fetchone()
            if row:
                return _application_public(row, conn)
    return None


# ---------------------------------------------------------------------------
# 审批：消费完整评估单、签发限值、固化轮次
# ---------------------------------------------------------------------------
def _resolve_limit(app_row: sqlite3.Row, override: Any) -> tuple[float, str, str]:
    """返回 (limit_mm, limit_text, 依据说明)。"""
    if override not in (None, ""):
        try:
            value = parse_deflection(override)
        except ValueError as exc:
            raise HTTPException(422, f"批准位移上限无效：{exc}") from exc
        return value, f"{_display_number(value)}", "审批接口指定的新位移上限"
    if app_row["proposed_limit_raw"] not in (None, ""):
        value = app_row["proposed_limit_mm"]
        if value is None:
            value = parse_deflection(app_row["proposed_limit_raw"])
        return float(value), str(app_row["proposed_limit_raw"]), "评估单登记的拟定位移上限"
    sheet = json.loads(app_row["sheet"] or "{}")
    steps = sheet.get("steps") or []
    if not steps:
        raise HTTPException(422, "评估单缺少完整载荷基准数据，不能批准新位移上限")
    values = [float(s.get("deflection_mm") or parse_deflection(s.get("参考挠度"))) for s in steps]
    value = max(values)
    return value, f"{_display_number(value)}", "完整基准单最大参考挠度（未另行指定上限时）"


def consume_application(app_id: int, *, limit: Any = None, approver: str = "",
                        threshold_id: int | None = None) -> dict[str, Any]:
    """消费评估单并签发限值（仅操作基准库）。幂等：已消费则复用原签发记录。"""
    with database() as conn:
        app_row = conn.execute(
            "SELECT * FROM evaluation_applications WHERE id=?", (app_id,)
        ).fetchone()
        if app_row is None:
            raise HTTPException(404, f"载荷基准评估单 {app_id} 不存在")

        existing = conn.execute(
            "SELECT * FROM limit_issuances WHERE application_id=?", (app_id,)
        ).fetchone()
        if existing is not None:
            app = _application_public(conn.execute(
                "SELECT * FROM evaluation_applications WHERE id=?", (app_id,)
            ).fetchone(), conn)
            return {
                "reused": True,
                "application": app,
                "issuance": _issuance_public(existing),
                "limit_mm": existing["limit_mm"],
                "limit_text": existing["limit_text"],
                "message": f"评估单 {app_row['application_no']} 已消费，限值 {existing['limit_text']} mm "
                           f"沿用原签发记录 {existing['issuance_no']}（基准第 {existing['round_no']} 轮）",
            }

        sheet = json.loads(app_row["sheet"] or "{}")
        steps = sheet.get("steps") or []
        missing = find_missing_steps(
            [{"step_no": s.get("加载步骤") or s.get("step_no"),
              "order": s.get("step_order") or step_order(s.get("加载步骤") or s.get("step_no"))}
             for s in steps],
            [],
        )
        if not steps or missing:
            raise HTTPException(
                422,
                f"审批被拒绝：载荷基准评估单 {app_row['application_no']} 未消费完整基准单，"
                f"缺少 {'、'.join(missing) if missing else '加载步数据'}，不能批准新位移上限",
            )

        limit_mm, limit_text, basis = _resolve_limit(app_row, limit)
        tid = threshold_id if threshold_id is not None else app_row["threshold_module_id"]
        if tid is None:
            raise HTTPException(422, f"评估单 {app_row['application_no']} 未关联阈值方案，无法签发位移上限")
        threshold_entry = _find_threshold_entry(tid)
        threshold_name = app_row["threshold_name"] or (
            str(threshold_entry.get("方案名称", "")) if threshold_entry else "")

        created_at, ts = _now()
        seq = conn.execute("SELECT COUNT(*) AS c FROM limit_issuances").fetchone()["c"] + 1
        issuance_no = f"LIMIT-{seq:04d}"
        basis_snapshot = [
            {
                "加载步骤": s.get("加载步骤") or s.get("step_no"),
                "参考挠度": s.get("参考挠度", s.get("deflection_mm")),
                "deflection_mm": s.get("deflection_mm"),
                "单位": s.get("单位", "mm"),
            }
            for s in steps
        ]
        conn.execute(
            "INSERT INTO limit_issuances(issuance_no,application_id,application_no,"
            "threshold_module_id,threshold_name,segment,test_no,baseline_import_id,round_no,"
            "content_sha256,limit_mm,limit_text,limit_basis,basis_snapshot,approver,status,"
            "issued_at,issued_ts)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (issuance_no, app_id, app_row["application_no"], tid, threshold_name,
             app_row["segment"], app_row["test_no"], app_row["import_id"], app_row["round_no"],
             sheet.get("内容指纹", ""), limit_mm, limit_text, basis,
             json.dumps(basis_snapshot, ensure_ascii=False), approver, "已签发",
             created_at, ts),
        )
        issuance_id = conn.execute("SELECT last_insert_rowid() AS id").fetchone()["id"]
        conn.execute(
            "UPDATE evaluation_applications SET status='已批准', consumed=1, consumed_at=?,"
            "threshold_module_id=?, threshold_name=? WHERE id=?",
            (created_at, tid, threshold_name, app_id),
        )
        _event(conn, "批准位移上限并消费评估单", test_no=app_row["test_no"],
               ref_type="issuance", ref_id=issuance_id,
               detail={"issuance_no": issuance_no, "application_no": app_row["application_no"],
                       "limit_mm": limit_mm, "round_no": app_row["round_no"],
                       "baseline_import_id": app_row["import_id"], "approver": approver})
        issuance_row = conn.execute("SELECT * FROM limit_issuances WHERE id=?", (issuance_id,)).fetchone()
        app_row2 = conn.execute("SELECT * FROM evaluation_applications WHERE id=?", (app_id,)).fetchone()
        return {
            "reused": False,
            "application": _application_public(app_row2, conn),
            "issuance": _issuance_public(issuance_row),
            "limit_mm": limit_mm,
            "limit_text": limit_text,
            "message": (
                f"阈值方案 #{tid} 已批准新位移上限 {limit_text} mm；完整载荷基准评估单 "
                f"{app_row['application_no']} 已消费，限值单 {issuance_no} 固化基准"
                f"「{app_row['test_no']}」第 {app_row['round_no']} 轮（导入 #{app_row['import_id']}，"
                f"指纹 {str(sheet.get('内容指纹',''))[:12]}）"
            ),
        }


def _issuance_public(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "issuance_id": row["id"],
        "限值签发编号": row["issuance_no"],
        "issuance_no": row["issuance_no"],
        "评估申请编号": row["application_no"],
        "application_no": row["application_no"],
        "application_id": row["application_id"],
        "阈值方案id": row["threshold_module_id"],
        "threshold_module_id": row["threshold_module_id"],
        "阈值方案名称": row["threshold_name"],
        "threshold_name": row["threshold_name"],
        "桥段": row["segment"],
        "segment": row["segment"],
        "试验编号": row["test_no"],
        "test_no": row["test_no"],
        "当时基准导入id": row["baseline_import_id"],
        "baseline_import_id": row["baseline_import_id"],
        "当时基准轮次": row["round_no"],
        "round_no": row["round_no"],
        "基准内容指纹": row["content_sha256"],
        "content_sha256": row["content_sha256"],
        "位移上限": row["limit_text"],
        "limit_text": row["limit_text"],
        "limit_mm": row["limit_mm"],
        "limit_basis": row["limit_basis"],
        "依据步骤快照": json.loads(row["basis_snapshot"] or "[]"),
        "basis_snapshot": json.loads(row["basis_snapshot"] or "[]"),
        "审批人": row["approver"],
        "approver": row["approver"],
        "status": row["status"],
        "issued_at": row["issued_at"],
    }


def write_issuance_into_threshold_entry(entry: dict[str, Any], result: Mapping[str, Any]) -> None:
    """把签发结果回写进 threshold_cfg 模块记录（在其 store 写事务内调用）。"""
    issuance = result["issuance"]
    application = result["application"]
    entry["位移上限"] = result.get("limit_text") or issuance["limit_text"]
    entry["位移上限数值"] = result.get("limit_mm", issuance["limit_mm"])
    entry["位移上限_mm"] = result.get("limit_mm", issuance["limit_mm"])
    entry["评估申请编号"] = issuance["application_no"]
    entry["评估单编号"] = issuance["application_no"]
    entry["载荷基准评估单"] = issuance["application_no"]
    entry["基准试验编号"] = issuance["test_no"]
    entry["基准轮次"] = issuance["round_no"]
    entry["基准导入id"] = issuance["baseline_import_id"]
    entry["基准内容指纹"] = issuance["content_sha256"]
    entry["限值签发编号"] = issuance["issuance_no"]
    entry["基准依据快照"] = json.dumps(issuance.get("basis_snapshot", []), ensure_ascii=False)
    entry["status"] = "已确认"
    entry["pending"] = False
    entry["abnormal"] = False


def approve_evaluation(eval_id: int, data: Mapping[str, Any] | BaseModel | None = None) -> dict[str, Any]:
    """评估单审批入口：消费评估单、签发限值并回写阈值方案记录。"""
    payload = _as_dict(data)
    limit = _pick(payload, "limit", default=None)
    approver = str(_pick(payload, "approver", default="") or "").strip()
    threshold_id = _pick(payload, "threshold_id", default=None)
    result = consume_application(
        eval_id, limit=limit, approver=approver,
        threshold_id=int(threshold_id) if threshold_id not in (None, "") and str(threshold_id).isdigit() else None,
    )
    tid = result["issuance"]["threshold_module_id"]
    threshold_entry = None
    with store.edit("threshold_cfg"):
        threshold_entry = store.find("threshold_cfg", int(tid)) if tid is not None else None
        if threshold_entry is None:
            raise HTTPException(404, f"阈值方案 {tid} 不存在，限值已签发但未能回写阈值记录")
        write_issuance_into_threshold_entry(threshold_entry, result)
    return {
        "ok": True,
        "message": result["message"],
        "reused": result["reused"],
        "application": result["application"],
        "issuance": result["issuance"],
        "threshold": threshold_entry,
    }


def approve_threshold(threshold_id: int, data: Mapping[str, Any] | BaseModel | None = None) -> dict[str, Any]:
    """阈值审批接口的基准联动版本：按阈值方案找到本次已关联的评估申请并审批。"""
    payload = _as_dict(data)
    limit = _pick(payload, "limit", default=None)
    approver = str(_pick(payload, "approver", default="") or "").strip()
    eval_ref = _pick(payload, "application_no", default=None) or _pick(payload, "evaluation_id", default=None)
    with store.edit("threshold_cfg"):
        entry = store.find("threshold_cfg", threshold_id)
        if entry is None:
            raise HTTPException(404, f"阈值方案 {threshold_id} 不存在")
        app = find_application_for_threshold_entry(entry, payload)
        if app is None and eval_ref not in (None, ""):
            with database() as conn:
                row = conn.execute(
                    "SELECT * FROM evaluation_applications WHERE application_no=? OR id=?",
                    (str(eval_ref), str(eval_ref)),
                ).fetchone()
                if row is None and str(eval_ref).isdigit():
                    row = conn.execute(
                        "SELECT * FROM evaluation_applications WHERE id=?", (int(eval_ref),)
                    ).fetchone()
            if row is not None:
                app = _application_public(row)
        if app is None:
            raise HTTPException(
                409,
                f"阈值方案 #{threshold_id} 尚未关联载荷基准评估申请，不能按基准审批位移上限；"
                f"请先通过 /api/baseline/evaluations 建立评估单并关联该阈值方案",
            )
        result = consume_application(
            app["id"], limit=limit, approver=approver, threshold_id=threshold_id
        )
        write_issuance_into_threshold_entry(entry, result)
        return {
            "ok": True,
            "message": result["message"],
            "reused": result["reused"],
            "application": result["application"],
            "issuance": result["issuance"],
            "threshold": entry,
            "receipt": build_receipt_dict(app["id"]),
        }


def list_issuances(threshold_id: int | None = None, test_no: str | None = None) -> list[dict[str, Any]]:
    sql = "SELECT * FROM limit_issuances WHERE 1=1"
    params: list[Any] = []
    if threshold_id is not None:
        sql += " AND threshold_module_id=?"
        params.append(threshold_id)
    if test_no:
        sql += " AND test_no=?"
        params.append(test_no)
    sql += " ORDER BY id DESC"
    with database() as conn:
        return [_issuance_public(row) for row in conn.execute(sql, params).fetchall()]


def get_issuance(issuance_id: int) -> dict[str, Any]:
    with database() as conn:
        row = conn.execute("SELECT * FROM limit_issuances WHERE id=?", (issuance_id,)).fetchone()
        if row is None:
            raise HTTPException(404, f"限值签发记录 {issuance_id} 不存在")
        return _issuance_public(row)


# ---------------------------------------------------------------------------
# 回执：原上限依据已获批 / 需要复核新实验结果
# ---------------------------------------------------------------------------
def build_receipt(conn: sqlite3.Connection, app_row: sqlite3.Row) -> dict[str, Any]:
    app_no = app_row["application_no"]
    test_no = app_row["test_no"]
    selected_round = app_row["round_no"] or 0
    issuance = conn.execute(
        "SELECT * FROM limit_issuances WHERE application_id=?", (app_row["id"],)
    ).fetchone()
    later = conn.execute(
        "SELECT * FROM baseline_imports WHERE test_no=? AND status='有效' AND round_no>? "
        "ORDER BY round_no",
        (test_no, selected_round),
    ).fetchall()
    changes: list[dict[str, Any]] = []
    if later:
        selected_steps = {
            s["加载步骤"]: s for s in json.loads(app_row["sheet"] or "{}").get("steps", [])
        }
        latest = later[-1]
        latest_steps = _round_steps(conn, latest["id"])
        latest_map = {s["加载步骤"]: s for s in latest_steps}
        for label, latest_step in latest_map.items():
            old = selected_steps.get(label)
            old_value = old.get("deflection_mm") if old else None
            new_value = latest_step.get("deflection_mm")
            if old_value is None or float(old_value) != float(new_value):
                changes.append({
                    "加载步骤": label,
                    "原参考挠度": old_value,
                    "新参考挠度": new_value,
                    "单位": latest_step.get("单位", "mm"),
                })

    base_approved = issuance is not None or bool(app_row["consumed"])
    if later:
        state = "需要复核新实验结果"
        parts = [
            f"评估申请 {app_no} 选中基准「{test_no}」第 {selected_round} 轮"
            f"（导入记录 #{app_row['import_id']}）作为位移上限依据"
        ]
        if base_approved and issuance is not None:
            parts.append(
                f"原上限依据已获批：限值单 {issuance['issuance_no']} 已按该轮签发位移上限 "
                f"{issuance['limit_text']} mm，当时轮次与内容指纹可核查"
            )
        elif base_approved:
            parts.append("原上限依据已获批")
        latest = later[-1]
        change_text = ""
        if changes:
            change_text = "；".join(
                f"加载步「{c['加载步骤']}」参考挠度 {c['原参考挠度']}→{c['新参考挠度']} mm"
                for c in changes
            ) + "；"
        parts.append(
            f"选择 {test_no} 后发生补测：实验员已送达第 {latest['round_no']} 轮新基准"
            f"（导入记录 #{latest['id']}，{latest['created_at']}），{change_text}"
            f"回执结论为「需要复核新实验结果」，复核通过后再决定是否调整限值"
        )
        message = "；".join(parts) + "。"
    elif base_approved and issuance is not None:
        state = "原上限依据已获批"
        message = (
            f"评估申请 {app_no} 的原上限依据已获批：基准「{test_no}」第 {selected_round} 轮"
            f"（导入记录 #{app_row['import_id']}，指纹 {issuance['content_sha256'][:12]}）"
            f"对应的完整载荷基准评估单已消费，位移上限 {issuance['limit_text']} mm 已签发"
            f"（限值单 {issuance['issuance_no']}），目前无更新的补测轮次。"
        )
    elif base_approved:
        state = "原上限依据已获批"
        message = f"评估申请 {app_no} 的原上限依据已获批，限值记录待补全。"
    else:
        state = "待审批"
        message = (
            f"评估申请 {app_no} 已选定基准「{test_no}」第 {selected_round} 轮，"
            f"尚未批准位移上限；审批消费完整评估单后将签发限值并出具回执。"
        )
    return {
        "application_id": app_row["id"],
        "评估申请编号": app_no,
        "application_no": app_no,
        "试验编号": test_no,
        "selected_round_no": selected_round,
        "selected_import_id": app_row["import_id"],
        "receipt_state": state,
        "回执状态": state,
        "base_basis_approved": base_approved,
        "original_basis_approved": base_approved,
        "review_new_results": bool(later),
        "需要复核新实验结果": bool(later),
        "new_rounds": [
            {"import_id": r["id"], "round_no": r["round_no"],
             "content_sha256": r["content_sha256"], "created_at": r["created_at"]}
            for r in later
        ],
        "changes": changes,
        "issuance_no": issuance["issuance_no"] if issuance else None,
        "limit_mm": issuance["limit_mm"] if issuance else None,
        "message": message,
        "回执": message,
    }


def build_receipt_dict(eval_id: int) -> dict[str, Any]:
    with database() as conn:
        row = conn.execute("SELECT * FROM evaluation_applications WHERE id=?", (eval_id,)).fetchone()
        if row is None:
            raise HTTPException(404, f"载荷基准评估单 {eval_id} 不存在")
        return build_receipt(conn, row)


# 便于直接调用方使用的短别名。
get_receipt = build_receipt_dict


def list_events(test_no: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
    sql = "SELECT * FROM baseline_events WHERE 1=1"
    params: list[Any] = []
    if test_no:
        sql += " AND test_no=?"
        params.append(test_no)
    sql += " ORDER BY id DESC LIMIT ?"
    params.append(min(max(limit, 1), 500))
    with database() as conn:
        return [
            {"id": r["id"], "created_at": r["created_at"], "kind": r["kind"],
             "test_no": r["test_no"], "ref_type": r["ref_type"], "ref_id": r["ref_id"],
             "detail": json.loads(r["detail"] or "{}")}
            for r in conn.execute(sql, params).fetchall()
        ]


# ---------------------------------------------------------------------------
# HTTP 契约模型（文档与校验；核心函数同时接受裸字典）
# ---------------------------------------------------------------------------
class BaselineImportRequest(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)

    test_no: str | None = Field(default=None, alias="试验编号")
    segment: str | None = Field(default=None, alias="桥段")
    load_level: str | None = Field(default=None, alias="载荷级别")
    message: str | None = Field(default=None, alias="报文内容")
    filename: str | None = Field(default=None, alias="文件名称")
    steps: list[dict[str, Any]] | None = Field(default=None, alias="加载步骤")
    expected_steps: list[Any] | None = Field(default=None, alias="应有加载步")
    remark: str | None = Field(default=None, alias="备注说明")


class StepRegistrationRequest(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)

    test_no: str = Field(alias="试验编号")
    step_no: str = Field(alias="加载步骤")
    deflection: Any = Field(alias="参考挠度")
    segment: str | None = Field(default=None, alias="桥段")
    load_level: str | None = Field(default=None, alias="载荷级别")
    unit: str | None = Field(default="mm", alias="单位")
    remark: str | None = Field(default=None, alias="备注说明")


class EvaluationRequest(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)

    test_no: str = Field(alias="试验编号")
    evaluator: str | None = Field(default=None, alias="评估员")
    application_no: str | None = Field(default=None, alias="评估申请编号")
    segment: str | None = Field(default=None, alias="桥段")
    load_level: str | None = Field(default=None, alias="载荷级别")
    baseline_import_id: int | str | None = Field(default=None, alias="基准导入id")
    round_no: int | str | None = Field(default=None, alias="基准轮次")
    threshold_id: int | str | None = Field(default=None, alias="阈值方案编号")
    threshold_name: str | None = Field(default=None, alias="方案名称")
    limit: Any = Field(default=None, alias="位移上限")
    remark: str | None = Field(default=None, alias="备注说明")


class ApprovalRequest(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)

    limit: Any = Field(default=None, alias="位移上限")
    approver: str | None = Field(default=None, alias="审批人")
    threshold_id: int | str | None = Field(default=None, alias="阈值方案编号")
    application_no: str | None = Field(default=None, alias="评估申请编号")
    evaluation_id: int | str | None = Field(default=None, alias="评估单id")
    remark: str | None = Field(default=None, alias="备注说明")


# ---------------------------------------------------------------------------
# 路由
# ---------------------------------------------------------------------------
@router.post("/api/baseline", summary="导入静载试验基准（集合根别名）", include_in_schema=False)
@router.post("/api/baseline/imports", summary="导入静载试验基准文件（按试验编号与加载步骤登记参考挠度）")
def api_import(payload: BaselineImportRequest) -> dict[str, Any]:
    return import_baseline(payload)


@router.post("/api/baseline/import", summary="导入静载试验基准（别名路径）", include_in_schema=False)
def api_import_alias(payload: BaselineImportRequest) -> dict[str, Any]:
    return import_baseline(payload)


@router.post("/api/static-load/imports", summary="导入静载试验基准（静态载荷别名路径）", include_in_schema=False)
def api_import_static_alias(payload: BaselineImportRequest) -> dict[str, Any]:
    return import_baseline(payload)


@router.post("/api/anomaly/baseline/imports", summary="异常检测-静载基准导入（模块归属别名路径）",
              include_in_schema=False)
def api_import_anomaly_alias(payload: BaselineImportRequest) -> dict[str, Any]:
    return import_baseline(payload)


@router.post("/api/static-baseline/imports", include_in_schema=False)
def api_import_static_kebab_alias(payload: BaselineImportRequest) -> dict[str, Any]:
    return import_baseline(payload)


@router.post("/api/load-baseline/imports", include_in_schema=False)
def api_import_load_baseline_alias(payload: BaselineImportRequest) -> dict[str, Any]:
    return import_baseline(payload)


@router.post("/api/baseline/imports/text", summary="以原始报文文本导入基准（表头经查询参数给出）")
async def api_import_text(
    request: Request,
    试验编号: str = Query(..., description="试验编号，如 F4"),
    桥段: str | None = Query(default=None),
    载荷级别: str | None = Query(default=None),
    文件名称: str | None = Query(default=None),
) -> dict[str, Any]:
    raw = (await request.body()).decode("utf-8", errors="replace")
    return import_baseline({
        "试验编号": 试验编号, "桥段": 桥段 or "", "载荷级别": 载荷级别 or "",
        "报文内容": raw, "文件名称": 文件名称 or "",
    })


@router.get("/api/baseline/imports", summary="查询基准导入记录（含失败记录与原失败原因）")
def api_list_imports(
    test_no: str | None = Query(default=None, alias="试验编号"),
    status: str | None = Query(default=None),
) -> dict[str, Any]:
    items = list_imports(test_no=test_no, status=status)
    return {"items": items, "total": len(items)}


@router.get("/api/baseline/failures", summary="查询被拒绝的基准导入及原失败原因")
def api_list_failures(test_no: str | None = Query(default=None, alias="试验编号")) -> dict[str, Any]:
    items = list_failures(test_no=test_no)
    return {"items": items, "total": len(items)}


@router.get("/api/baseline/imports/{import_id}", summary="导入记录详情（保留的文件、已检步骤与失败原因）")
def api_get_import(import_id: int) -> dict[str, Any]:
    return get_import(import_id)


@router.get("/api/baseline/rounds", summary="有效基准轮次列表（每轮含完整步骤快照）")
def api_list_rounds(test_no: str | None = Query(default=None, alias="试验编号")) -> dict[str, Any]:
    items = list_rounds(test_no=test_no)
    return {"items": items, "total": len(items)}


@router.get("/api/baseline/rounds/{import_id}", summary="核查某一基准轮次的完整快照")
def api_get_round(import_id: int) -> dict[str, Any]:
    return get_round(import_id)


@router.post("/api/baseline/steps", summary="按试验编号和加载步骤登记单条参考挠度")
def api_register_step(payload: StepRegistrationRequest) -> dict[str, Any]:
    return register_step(payload)


@router.get("/api/baseline/steps", summary="查询当前参考挠度台账")
def api_list_steps(
    test_no: str | None = Query(default=None, alias="试验编号"),
    step_no: str | None = Query(default=None, alias="加载步骤"),
) -> dict[str, Any]:
    items = list_step_records(test_no=test_no, step_no=step_no)
    return {"items": items, "total": len(items)}


@router.post("/api/baseline/evaluations", summary="建立载荷基准评估单（评估申请，选定基准轮次并关联阈值方案）")
def api_create_evaluation(payload: EvaluationRequest) -> dict[str, Any]:
    return create_evaluation(payload)


@router.get("/api/baseline/evaluations", summary="查询载荷基准评估单")
def api_list_evaluations(
    test_no: str | None = Query(default=None, alias="试验编号"),
    status: str | None = Query(default=None),
) -> dict[str, Any]:
    items = list_evaluations(test_no=test_no, status=status)
    return {"items": items, "total": len(items)}


@router.get("/api/baseline/evaluations/{eval_id}", summary="评估单详情（含回执状态）")
def api_get_evaluation(eval_id: int) -> dict[str, Any]:
    return get_evaluation(eval_id)


@router.post("/api/baseline/evaluations/{eval_id}/approve",
             summary="审批评估单：消费完整基准单、签发限值并调整阈值方案位移上限")
def api_approve_evaluation(eval_id: int, payload: ApprovalRequest | None = Body(default=None)) -> dict[str, Any]:
    return approve_evaluation(eval_id, payload)


@router.get("/api/baseline/evaluations/{eval_id}/receipt",
            summary="评估回执：说明原上限依据已获批或新实验结果需复核")
def api_get_receipt(eval_id: int) -> dict[str, Any]:
    return build_receipt_dict(eval_id)


@router.post("/api/baseline/evaluations/{eval_id}/receipt", include_in_schema=False)
def api_post_receipt(eval_id: int) -> dict[str, Any]:
    return build_receipt_dict(eval_id)


@router.post("/api/threshold_cfg/{threshold_id}/approve",
             summary="阈值审批接口：用本次已关联的评估申请调整桥段位移上限")
def api_approve_threshold(threshold_id: int, payload: ApprovalRequest | None = Body(default=None)) -> dict[str, Any]:
    return approve_threshold(threshold_id, payload)


@router.post("/api/thresholds/{threshold_id}/approve", include_in_schema=False)
def api_approve_threshold_alias(threshold_id: int,
                                payload: ApprovalRequest | None = Body(default=None)) -> dict[str, Any]:
    return approve_threshold(threshold_id, payload)


@router.post("/api/baseline/thresholds/{threshold_id}/approve", include_in_schema=False)
def api_approve_threshold_baseline_alias(threshold_id: int,
                                         payload: ApprovalRequest | None = Body(default=None)) -> dict[str, Any]:
    return approve_threshold(threshold_id, payload)


@router.get("/api/baseline/limits", summary="已签发限值列表（可核查当时所用基准轮次）")
def api_list_issuances(
    threshold_id: int | None = Query(default=None, alias="阈值方案id"),
    test_no: str | None = Query(default=None, alias="试验编号"),
) -> dict[str, Any]:
    items = list_issuances(threshold_id=threshold_id, test_no=test_no)
    return {"items": items, "total": len(items)}


@router.get("/api/baseline/limits/{issuance_id}", summary="限值签发详情与基准轮次依据快照")
def api_get_issuance(issuance_id: int) -> dict[str, Any]:
    return get_issuance(issuance_id)


@router.get("/api/baseline/events", summary="基准领域事件流水（导入/拒绝/补测/审批/签发）")
def api_list_events(test_no: str | None = Query(default=None, alias="试验编号")) -> dict[str, Any]:
    items = list_events(test_no=test_no)
    return {"items": items, "total": len(items)}


@router.get("/api/baseline", summary="静载试验基准能力索引与当前汇总")
def api_baseline_index() -> dict[str, Any]:
    """集合根索引：方便评估员/对接方发现入库、评估、审批、回执与核查接口。"""
    with database() as conn:
        imports_total = conn.execute("SELECT COUNT(*) AS c FROM baseline_imports").fetchone()["c"]
        rounds_total = conn.execute(
            "SELECT COUNT(*) AS c FROM baseline_imports WHERE status='有效'"
        ).fetchone()["c"]
        failures_total = conn.execute(
            "SELECT COUNT(*) AS c FROM baseline_imports WHERE status='失败'"
        ).fetchone()["c"]
        evaluations_total = conn.execute(
            "SELECT COUNT(*) AS c FROM evaluation_applications"
        ).fetchone()["c"]
        consumed_total = conn.execute(
            "SELECT COUNT(*) AS c FROM evaluation_applications WHERE consumed=1"
        ).fetchone()["c"]
        issuances_total = conn.execute("SELECT COUNT(*) AS c FROM limit_issuances").fetchone()["c"]
        review_total = conn.execute(
            "SELECT COUNT(*) AS c FROM evaluation_applications WHERE review_required=1"
        ).fetchone()["c"]
    return {
        "ok": True,
        "feature": "静载试验基准导入与载荷基准评估联动",
        "contract": {
            "import": "POST /api/baseline/imports（同试验编号+同报文内容幂等复用）",
            "import_detail": "GET /api/baseline/imports/{import_id}（失败记录含原失败原因）",
            "failures": "GET /api/baseline/failures",
            "rounds": "GET /api/baseline/rounds[/{import_id}]",
            "steps": "POST/GET /api/baseline/steps",
            "evaluations": "POST/GET /api/baseline/evaluations[/{id}]",
            "approve_evaluation": "POST /api/baseline/evaluations/{id}/approve",
            "receipt": "GET /api/baseline/evaluations/{id}/receipt",
            "threshold_approve": "POST /api/threshold_cfg/{threshold_id}/actions 或 /api/threshold_cfg/{id}/approve",
            "limits": "GET /api/baseline/limits[/{id}]（核查当时所用轮次）",
            "events": "GET /api/baseline/events",
            "intake": "POST /api/intake/static_baseline",
        },
        "summary": {
            "imports": imports_total,
            "rounds": rounds_total,
            "failed_imports": failures_total,
            "evaluations": evaluations_total,
            "consumed_evaluations": consumed_total,
            "issued_limits": issuances_total,
            "review_required_applications": review_total,
        },
    }


# 异常检测模块归属别名：同一套领域能力同时挂载在 /api/anomaly_detect/baseline/*
# 下，便于按模块 key 对接；行为与 /api/baseline/* 完全一致，且不进入 OpenAPI 文档。
_ANOMALY_DETECT_ALIASES: list[tuple[str, str, Any]] = [
    ("POST", "/api/anomaly_detect/baseline/imports", api_import),
    ("GET", "/api/anomaly_detect/baseline/imports", api_list_imports),
    ("GET", "/api/anomaly_detect/baseline/failures", api_list_failures),
    ("GET", "/api/anomaly_detect/baseline/imports/{import_id}", api_get_import),
    ("GET", "/api/anomaly_detect/baseline/rounds", api_list_rounds),
    ("GET", "/api/anomaly_detect/baseline/rounds/{import_id}", api_get_round),
    ("POST", "/api/anomaly_detect/baseline/steps", api_register_step),
    ("GET", "/api/anomaly_detect/baseline/steps", api_list_steps),
    ("POST", "/api/anomaly_detect/baseline/evaluations", api_create_evaluation),
    ("GET", "/api/anomaly_detect/baseline/evaluations", api_list_evaluations),
    ("GET", "/api/anomaly_detect/baseline/evaluations/{eval_id}", api_get_evaluation),
    ("POST", "/api/anomaly_detect/baseline/evaluations/{eval_id}/approve", api_approve_evaluation),
    ("GET", "/api/anomaly_detect/baseline/evaluations/{eval_id}/receipt", api_get_receipt),
    ("GET", "/api/anomaly_detect/baseline/limits", api_list_issuances),
    ("GET", "/api/anomaly_detect/baseline/limits/{issuance_id}", api_get_issuance),
    ("GET", "/api/anomaly_detect/baseline/events", api_list_events),
]
for _method, _path, _endpoint in _ANOMALY_DETECT_ALIASES:
    router.add_api_route(_path, _endpoint, methods=[_method], include_in_schema=False)
