"""Answer key of tests/evals/assess-kafka-flink.md as tests of assess.py.

Run from the streaming-etl-skill folder:  python -I -m unittest discover -s tests -v
"""

from __future__ import annotations

import copy
import importlib.util
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location(
    "assess", ROOT / "streaming-etl-assess" / "scripts" / "assess.py"
)
assess = importlib.util.module_from_spec(spec)
sys.modules["assess"] = assess
spec.loader.exec_module(assess)


def setv(item: dict, value: str, evidence: str = "file:1") -> None:
    item.update(answer=value, evidence=evidence if value in ("yes", "no") else "")


def segment(name: str, **values: str) -> dict:
    seg = {"name": name}
    for key, q in assess.kbdata.load_rubric()["segment_questions"].items():
        seg[key] = {"q": q, "answer": "", "evidence": ""}
        setv(seg[key], values.get(key, "unknown"))
    return seg


def kafka_flink() -> dict:
    """Answers that the kafka-flink evidence supports (see tests/evals/assess-kafka-flink.md)."""
    a = assess.build_template()
    for cid, item in a["cases"].items():
        setv(
            item,
            "yes" if cid in ("C1", "C6") else "no",
            "file:1" if cid in ("C1", "C6") else "",
        )
    for k, item in a["patterns"].items():
        setv(item, "yes" if k == "B" else "no", "file:1" if k == "B" else "")
    a["segments"] = [
        segment(
            "exchange.trades -> Flink job",
            input_replayable="yes",
            progress_durable="yes",
            output_atomic="yes",
            reads_committed_only="n/a",
            loses_records_on_failure="yes",
        ),
        segment(
            "exchange.symbol-statistics -> ClickHouse",
            input_replayable="yes",
            progress_durable="yes",
            output_atomic="yes",
            reads_committed_only="unknown",
            loses_records_on_failure="no",
        ),
        segment(
            "exchange.symbol-statistics -> Druid",
            input_replayable="yes",
            progress_durable="yes",
            output_atomic="yes",
            reads_committed_only="yes",
            loses_records_on_failure="no",
        ),
    ]
    yes = {"COR-1", "TIM-0", "TIM-1", "TIM-2b", "REC-1", "OBS-1"}
    no = {
        "COR-3a",
        "COR-3b",
        "TIM-2a",
        "TIM-3a",
        "TIM-3b",
        "REC-2a",
        "REC-2b",
        "REC-2c",
        "REC-3a",
        "REC-3b",
        "OBS-2a",
        "OBS-2b",
        "OBS-2c",
        "OBS-2d",
        "OBS-2e",
        "OBS-3a",
        "OBS-3b",
        "DQ-1",
        "DQ-2a",
        "DQ-2b",
        "DQ-3a",
        "DQ-3b",
        "DQ-3c",
        "EVO-1",
        "EVO-2",
        "EVO-3",
        "CST-0",
    }
    for cid, item in a["checks"].items():
        setv(item, "yes" if cid in yes else "no" if cid in no else "unknown")
    violated = {"P6", "P8", "P15", "P16", "P17", "P18", "P19", "P21", "P24"}
    for pid, item in a["principles"].items():
        setv(item, "no" if pid in violated else "yes")
    for item in a["mistakes"].values():
        setv(item, "no", "")
    for item in a["mode"].values():
        setv(item, "unknown")
    a["mode"]["runs_continuously"].update(answer="yes", evidence="docker-compose.yml:1")
    setv(a["passthrough_component"], "no")
    return a


class KafkaFlinkKey(unittest.TestCase):
    def setUp(self):
        self.a = kafka_flink()
        self.assertEqual(assess.validate(self.a), [])
        self.r = assess.compute(self.a)

    def test_scores(self):
        self.assertEqual(
            self.r["scores"],
            {
                "correctness": 1,
                "time": 1,
                "recoverability": 1,
                "observability": 1,
                "data_quality": 0,
                "evolvability": 0,
                "cost": "UNKNOWN",
            },
        )

    def test_segments(self):
        self.assertEqual(
            [g for _, g, _ in self.r["segments"]],
            ["at-most-once", "UNKNOWN", "exactly-once"],
        )
        self.assertEqual(self.r["end_to_end"], "at-most-once")

    def test_fix_order(self):
        order = [f["key"] for f in self.r["fixes"]]
        self.assertEqual(order, ["P17", "P18", "P16", "P6", "P15", "P19", "P21", "P8"])
        self.assertIn("P24", [k for k, *_ in self.r["skipped"]])

    def test_severity(self):
        sev = {p: s for p, s, *_ in self.r["violated"]}
        self.assertEqual(sev["P6"], "High")
        self.assertEqual(sev["P17"], "High")
        self.assertEqual(sev["P15"], "Medium")

    def test_no_architecture_change(self):
        self.assertEqual(self.r["arch_reasons"], [])

    def test_render_reports_missing_fix_text(self):
        text, missing = assess.render(self.a, self.r)
        self.assertEqual(missing[0], "P17")
        self.assertIn("No architecture change needed.", text)


class Rules(unittest.TestCase):
    def test_level_one_unknown_gives_unknown(self):
        a = kafka_flink()
        a["checks"]["DQ-1"].update(answer="unknown", evidence="")
        self.assertEqual(assess.compute(a)["scores"]["data_quality"], "UNKNOWN")

    def test_higher_level_unknown_keeps_score_with_note(self):
        a = kafka_flink()
        for cid in ("OBS-2a", "OBS-2b", "OBS-2c", "OBS-2d", "OBS-2e"):
            a["checks"][cid].update(answer="unknown", evidence="")
        r = assess.compute(a)
        self.assertEqual(r["scores"]["observability"], 1)
        self.assertEqual(r["notes"]["observability"], "level 2 UNKNOWN")

    def test_time_gate_no_gives_na(self):
        a = kafka_flink()
        setv(a["checks"]["TIM-0"], "no")
        self.assertEqual(assess.compute(a)["scores"]["time"], "N/A")

    def test_correctness_two_when_all_segments_exactly_once(self):
        a = kafka_flink()
        a["segments"] = [a["segments"][2]]
        self.assertEqual(assess.compute(a)["scores"]["correctness"], 2)

    def test_evidence_required(self):
        a = kafka_flink()
        a["checks"]["DQ-1"]["evidence"] = ""
        self.assertTrue(any("DQ-1" in e for e in assess.validate(a)))

    def test_two_patterns_rejected(self):
        a = kafka_flink()
        setv(a["patterns"]["A"], "yes")
        self.assertTrue(any("at most one pattern" in e for e in assess.validate(a)))

    def test_mode_mismatch_triggers_review(self):
        a = kafka_flink()
        setv(a["mode"]["loss_if_1h_late"], "no")
        r = assess.compute(a)
        self.assertTrue(
            r["arch_reasons"] and r["arch_reasons"][0].startswith("condition 1")
        )

    def test_pattern_outside_cases_triggers_review(self):
        a = kafka_flink()
        setv(a["patterns"]["B"], "no")
        setv(a["patterns"]["E"], "yes")
        self.assertTrue(
            any(x.startswith("condition 3") for x in assess.compute(a)["arch_reasons"])
        )

    def test_mistake_fix_uses_first_case_principle(self):
        a = kafka_flink()
        setv(
            a["mistakes"]["C1-1"], "yes"
        )  # C1 principles start with P7 (Correctness = 1 -> group 2)
        keys = [f["key"] for f in assess.compute(a)["fixes"]]
        self.assertLess(keys.index("C1-1"), keys.index("P15"))
        self.assertGreater(keys.index("C1-1"), keys.index("P6"))

    def test_input_not_modified(self):
        a = kafka_flink()
        before = copy.deepcopy(a)
        assess.compute(a)
        self.assertEqual(a, before)


class KbConsistency(unittest.TestCase):
    def test_every_case_principle_exists(self):
        principles = assess.kbdata.load_principles()
        for cid, case in assess.kbdata.load_cases().items():
            for pid in case["principles"]:
                self.assertIn(pid, principles, cid)


if __name__ == "__main__":
    unittest.main()
