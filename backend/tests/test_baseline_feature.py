"""静载试验基准导入 → 评估单 → 阈值审批 → 补测回执的全链路契约测试。

直接调用领域函数（与 tests/test_api.py 的风格一致），使用临时 sqlite 库，
覆盖任务描述中的全部业务规则：
- 按试验编号/加载步骤登记参考挠度，同内容复用轮次；
- 缺中间加载步：保留文件与已检数据、可取回原失败原因、补传成功；
- 别段同名加载步明确拒绝；
- 审批消费完整评估单并签发可核查轮次的限值；
- 8→10 更正形成新一轮，旧限值仍指向旧轮次；
- 选择 F4 后补测的回执区分“原上限依据已获批”与“需要复核新实验结果”；
- /api/intake/static_baseline 逐步登记契约。
"""

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

# 必须在导入 app.store（单例在导入时按 WORKBENCH_DB 建库）之前指定隔离库。
_MODULE_TMP = tempfile.mkdtemp(prefix="baseline-test-")
os.environ.setdefault("WORKBENCH_DB", str(Path(_MODULE_TMP) / "workbench.sqlite3"))

from fastapi import HTTPException  # noqa: E402

from app import baseline_feature as bf  # noqa: E402
from app.services.static_baseline import StaticBaselineService  # noqa: E402
from app.services.threshold_cfg import ThresholdCfgService  # noqa: E402
from app.store import store  # noqa: E402


def steps_f4(step4_value=8):
    """F4 标准五级加载序列；第 4 步参考挠度可在 8/10 之间更正。"""
    values = {"1": 1.2, "2": 3.5, "3": 5.8, "4": step4_value, "5": 11.0}
    return [
        {"加载步骤": label, "参考挠度": value, "单位": "mm"}
        for label, value in values.items()
    ]


def import_payload(test_no="F4", segment="青溪大桥第3跨", level="四级载荷",
                   steps=None, content=None, step4_value=8, **extra):
    payload = {
        "试验编号": test_no,
        "桥段": segment,
        "载荷级别": level,
        "加载步骤": steps if steps is not None else steps_f4(step4_value),
    }
    if content is not None:
        payload["报文内容"] = content
    payload.update(extra)
    return payload


class BaselineScenarioTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.bl_db = str(Path(self.tmp.name) / "baseline.sqlite3")
        self.env_patch = patch.dict(os.environ, {"BASELINE_DB": self.bl_db})
        self.env_patch.start()
        self.addCleanup(self.env_patch.stop)
        self.thresholds = ThresholdCfgService()

    def create_threshold(self, name="F4静载位移阈值方案", segment="青溪大桥第3跨",
                         limit="20"):
        entry, missing = self.thresholds.create_entry({
            "方案名称": name,
            "适用桥段": segment,
            "位移上限": limit,
            "登记编号": f"THRE-{name}",
            "负责人": "阈值审批员",
        })
        self.assertEqual(missing, [])
        return entry["id"]

    # -- 1. 成功入库与同内容复用 -------------------------------------------------
    def test_import_success_and_replay_reuses_round(self):
        first = bf.import_baseline(import_payload())
        self.assertEqual(first["status"], "有效")
        self.assertEqual(first["round_no"], 1)
        self.assertEqual(first["step_count"], 5)
        self.assertFalse(first["reused"])
        step4 = next(s for s in first["steps"] if s["加载步骤"] == "4")
        self.assertEqual(step4["参考挠度"], 8)

        again = bf.import_baseline(import_payload())
        self.assertTrue(again["reused"])
        self.assertEqual(again["import_id"], first["import_id"])
        self.assertEqual(again["round_no"], 1)
        self.assertEqual(len(bf.list_rounds("F4")), 1)
        self.assertEqual(len(bf.list_step_records("F4")), 5)

    # -- 2. 缺中间加载步：保留现场、取回原因、补传成功 ---------------------------
    def test_missing_intermediate_step_preserves_failure_and_allows_resend(self):
        broken = import_payload(
            test_no="F-MISS",
            steps=[
                {"加载步骤": "1", "参考挠度": 1.0},
                {"加载步骤": "2", "参考挠度": 3.0},
                {"加载步骤": "4", "参考挠度": 8.0},
                {"加载步骤": "5", "参考挠度": 11.0},
            ],
        )
        with self.assertRaises(HTTPException) as caught:
            bf.import_baseline(broken)
        self.assertEqual(caught.exception.status_code, 422)
        detail = caught.exception.detail
        self.assertIn("缺失中间加载步", detail)
        self.assertIn("第3加载步", detail)
        failed_id = int(detail.split("失败记录 #")[1].split(" ")[0])

        failed = bf.get_import(failed_id)
        self.assertEqual(failed["status"], "失败")
        self.assertIn("第3加载步", failed["failure_reason"])
        self.assertEqual(len(failed["已检步骤"]), 4)  # 已检数据保留
        self.assertIn("F-MISS", failed["报文内容"])    # 文件原文保留
        self.assertTrue(bf.list_failures("F-MISS"))

        # 补传完整文件（报文内容变化 → 新指纹、新一轮）
        complete = bf.import_baseline(import_payload(test_no="F-MISS"))
        self.assertEqual(complete["round_no"], 1)
        self.assertEqual(complete["step_count"], 5)

        # 原失败原因仍可取回
        old = bf.get_import(failed_id)
        self.assertEqual(old["status"], "失败")
        self.assertIn("第3加载步", old["失败原因"])
        self.assertEqual(len(bf.list_rounds("F-MISS")), 1)

    # -- 3. 别段同名加载步明确拒绝 ------------------------------------------------
    def test_same_named_step_from_other_segment_rejected(self):
        bf.import_baseline(import_payload(segment="青溪大桥第3跨"))

        # 同一试验编号却声明另一个桥段的同名加载步
        other_segment = import_payload(
            segment="南河大桥第1跨",
            steps=[{"加载步骤": "4", "参考挠度": 9.0}],
        )
        with self.assertRaises(HTTPException) as caught:
            bf.import_baseline(other_segment)
        self.assertEqual(caught.exception.status_code, 409)
        self.assertIn("南河大桥第1跨", caught.exception.detail)
        self.assertIn("拒绝", caught.exception.detail)

        # 逐步登记入口同样拒绝
        with self.assertRaises(HTTPException) as caught2:
            bf.register_step({
                "试验编号": "F4", "加载步骤": "4", "参考挠度": 9,
                "桥段": "南河大桥第1跨", "载荷级别": "四级载荷",
            })
        self.assertEqual(caught2.exception.status_code, 409)
        self.assertIn("别段同名加载步必须拒绝", caught2.exception.detail)

        # 同一文件内混入两个桥段也拒绝
        mixed = import_payload(
            test_no="F-MIX", segment="青溪大桥第3跨",
            steps=[
                {"加载步骤": "1", "参考挠度": 1.0, "桥段": "青溪大桥第3跨"},
                {"加载步骤": "2", "参考挠度": 2.0, "桥段": "南河大桥第1跨"},
                {"加载步骤": "3", "参考挠度": 3.0},
            ],
        )
        with self.assertRaises(HTTPException) as caught3:
            bf.import_baseline(mixed)
        self.assertEqual(caught3.exception.status_code, 409)

    # -- 4. 审批消费完整评估单并签发可核查轮次的限值 ------------------------------
    def test_approval_consumes_sheet_and_issuance_audits_round(self):
        bf.import_baseline(import_payload())
        tid = self.create_threshold()
        app = bf.create_evaluation({
            "试验编号": "F4", "评估员": "评估员甲",
            "阈值方案编号": tid,
            "位移上限": "12",
        })
        self.assertEqual(app["round_no"], 1)
        self.assertEqual(app["baseline_import_id"], app["评估单"]["基准导入id"])
        self.assertEqual(len(app["steps"]), 5)

        # 通用阈值审批接口（actions）联动评估单
        entry, message = self.thresholds.run_action(
            tid, "启用方案",
            context={"评估申请编号": app["评估申请编号"], "审批人": "审批员乙"},
        )
        self.assertIsNotNone(entry)
        self.assertEqual(entry["status"], "已确认")
        self.assertEqual(entry["位移上限"], "12")  # 评估单登记的上限
        self.assertEqual(entry["基准轮次"], 1)
        issuance_no = entry["限值签发编号"]

        issuances = bf.list_issuances(threshold_id=tid)
        self.assertEqual(len(issuances), 1)
        iss = bf.get_issuance(issuances[0]["id"])
        self.assertEqual(iss["当时基准轮次"], 1)
        self.assertEqual(iss["位移上限"], "12")
        self.assertEqual(iss["审批人"], "审批员乙")
        step4 = next(s for s in iss["依据步骤快照"] if s["加载步骤"] == "4")
        self.assertEqual(step4["参考挠度"], 8)  # 签发时固化的旧值

        # 重复审批幂等：复用同一张限值单，不重复消费
        entry2, msg2 = self.thresholds.run_action(
            tid, "启用方案", context={"评估申请编号": app["评估申请编号"]})
        self.assertEqual(entry2["限值签发编号"], issuance_no)
        self.assertEqual(len(bf.list_issuances(threshold_id=tid)), 1)
        self.assertIn("已消费", msg2)

    # -- 5. 8→10 更正轮次 + 补测回执 ---------------------------------------------
    def test_correction_creates_new_round_and_receipt_flags_review(self):
        r1 = bf.import_baseline(import_payload(step4_value=8))
        tid = self.create_threshold(name="F4审批方案")
        app = bf.create_evaluation({
            "试验编号": "F4", "评估员": "评估员甲", "阈值方案编号": tid,
        })
        # 未显式给上限 → 取完整单最大参考挠度 11
        result = bf.approve_evaluation(app["id"], {"审批人": "审批员乙"})
        self.assertFalse(result["reused"])
        self.assertEqual(result["issuance"]["limit_mm"], 11.0)
        self.assertEqual(result["issuance"]["round_no"], 1)

        # 实验员更正第 4 步 8 → 10，以新报文内容送达（新一轮）
        corrected = bf.import_baseline(import_payload(step4_value=10))
        self.assertEqual(corrected["round_no"], 2)
        step4_new = next(s for s in corrected["steps"] if s["加载步骤"] == "4")
        self.assertEqual(step4_new["参考挠度"], 10)
        self.assertTrue(corrected["notices"])
        notice = corrected["notices"][0]
        self.assertEqual(notice["application_no"], app["评估申请编号"])
        self.assertEqual(notice["receipt_state"], "需要复核新实验结果")

        # 相同更正报文再次送达 → 复用第 2 轮
        replay = bf.import_baseline(import_payload(step4_value=10))
        self.assertTrue(replay["reused"])
        self.assertEqual(replay["import_id"], corrected["import_id"])

        # 回执：原依据已获批 + 新结果需复核，且给出 8→10 变化
        receipt = bf.build_receipt_dict(app["id"])
        self.assertEqual(receipt["receipt_state"], "需要复核新实验结果")
        self.assertTrue(receipt["base_basis_approved"])
        self.assertIn("原上限依据已获批", receipt["message"])
        self.assertIn("需要复核新实验结果", receipt["message"])
        change = next(c for c in receipt["changes"] if c["加载步骤"] == "4")
        self.assertEqual(change["原参考挠度"], 8)
        self.assertEqual(change["新参考挠度"], 10)

        # 已签发限值仍核查到第 1 轮与旧快照 8，未被更正改写
        entry = store.find("threshold_cfg", tid)
        self.assertEqual(entry["基准轮次"], 1)
        iss = bf.list_issuances(threshold_id=tid)[0]
        self.assertEqual(iss["baseline_import_id"], r1["import_id"])
        old_step4 = next(s for s in iss["basis_snapshot"] if s["加载步骤"] == "4")
        self.assertEqual(old_step4["参考挠度"], 8)
        self.assertNotEqual(iss["content_sha256"], corrected["content_sha256"])

        # 基于第 2 轮建立新评估单并审批 → 新限值单指向第 2 轮（10 进入快照）
        app2 = bf.create_evaluation({
            "试验编号": "F4", "评估员": "评估员甲", "阈值方案编号": tid,
            "基准轮次": 2, "位移上限": "10",
        })
        self.assertEqual(app2["round_no"], 2)
        result2 = bf.approve_threshold(tid, {"评估申请编号": app2["评估申请编号"],
                                            "审批人": "审批员乙"})
        self.assertFalse(result2["reused"])
        self.assertEqual(result2["issuance"]["round_no"], 2)
        self.assertEqual(result2["threshold"]["位移上限"], "10")
        new_step4 = next(s for s in result2["issuance"]["依据步骤快照"]
                         if s["加载步骤"] == "4")
        self.assertEqual(new_step4["参考挠度"], 10)
        self.assertEqual(len(bf.list_issuances(threshold_id=tid)), 2)

    # -- 6. 无补测的申请回执说明原依据已获批 -------------------------------------
    def test_receipt_without_supplement_says_original_approved(self):
        bf.import_baseline(import_payload(test_no="F8", segment="湖滨大桥第2跨",
                                          level="三级载荷"))
        tid = self.create_threshold(name="F8阈值方案", segment="湖滨大桥第2跨")
        app = bf.create_evaluation({
            "试验编号": "F8", "评估员": "评估员丙", "阈值方案编号": tid,
            "位移上限": "9.5",
        })
        bf.approve_evaluation(app["id"])
        receipt = bf.build_receipt_dict(app["id"])
        self.assertEqual(receipt["receipt_state"], "原上限依据已获批")
        self.assertIn("原上限依据已获批", receipt["message"])
        self.assertFalse(receipt["review_new_results"])
        self.assertEqual(receipt["new_rounds"], [])

    # -- 7. 未关联评估单的阈值动作保持通用行为 -----------------------------------
    def test_plain_threshold_action_without_evaluation_unchanged(self):
        tid = self.create_threshold(name="普通阈值方案")
        entry, message = self.thresholds.run_action(tid, "启用方案")
        self.assertEqual(entry["status"], "已确认")
        self.assertNotIn("限值签发编号", entry)
        self.assertIn("已启用方案", message)

    # -- 8. intake 逐步登记契约与拒绝 --------------------------------------------
    def test_intake_static_baseline_registration(self):
        service = StaticBaselineService()
        entry, missing = service.create_entry({
            "试验编号": "F9", "加载步骤": "1", "参考挠度": "2.5",
            "桥段": "江口大桥第1跨", "载荷级别": "二级载荷", "单位": "mm",
        })
        self.assertEqual(missing, [])
        self.assertEqual(entry["试验编号"], "F9")
        self.assertEqual(entry["status"], "草稿")
        rows = store.rows("static_baseline")
        self.assertTrue(any(r["id"] == entry["id"] for r in rows))
        records = bf.list_step_records("F9")
        self.assertEqual(records[0]["参考挠度"], 2.5)

        with self.assertRaises(HTTPException) as caught:
            service.create_entry({
                "试验编号": "F9", "加载步骤": "1", "参考挠度": "3",
                "桥段": "别的桥", "载荷级别": "二级载荷",
            })
        self.assertEqual(caught.exception.status_code, 409)

        missing_entry, missing_fields = service.create_entry({
            "试验编号": "F10", "加载步骤": "1",
        })
        self.assertIsNone(missing_entry)
        self.assertIn("参考挠度", missing_fields)

    # -- 9. 原始报文文本（CSV/JSON 字符串）同样可导入 ----------------------------
    def test_raw_message_content_parsing(self):
        csv_content = (
            "加载步骤,参考挠度,单位\n"
            "1,1.0,mm\n2,3.0,mm\n3,5.0,mm\n4,8.0,mm\n5,11.0,mm\n"
        )
        result = bf.import_baseline({
            "试验编号": "F-CSV", "桥段": "CSV桥", "载荷级别": "四级",
            "报文内容": csv_content,
        })
        self.assertEqual(result["status"], "有效")
        self.assertEqual(result["step_count"], 5)
        self.assertEqual(result["content_kind"], "csv")


if __name__ == "__main__":
    unittest.main(verbosity=2)
