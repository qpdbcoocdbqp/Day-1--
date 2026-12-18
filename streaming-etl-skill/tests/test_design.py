"""Answer keys of tests/evals/design-scenarios.md as tests of design.py.

Run from the streaming-etl-skill folder:  python -I -m unittest discover -s tests -v
"""

from __future__ import annotations

import importlib.util
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location(
    "design", ROOT / "streaming-etl-design" / "scripts" / "design.py"
)
design = importlib.util.module_from_spec(spec)
sys.modules["design"] = design
spec.loader.exec_module(design)


def answers(cases: list[str], **sections: dict[str, str]) -> dict:
    a = design.build_template()
    for cid in a["cases"]:
        a["cases"][cid].update(
            answer="yes" if cid in cases else "no",
            evidence="user" if cid in cases else "",
        )
    for section, items in sections.items():
        for key, value in items.items():
            a[section][key].update(
                answer=value, evidence="user: test" if value != "unknown" else ""
            )
    for section in design.QUESTIONS:
        for item in a[section].values():
            if not item["answer"]:
                item["answer"] = "unknown"
    return a


def result(d: dict, decision: str) -> list[str]:
    return [r for name, r, _ in d["rows"] if name == decision]


S1 = answers(
    ["C1", "C2", "C4", "C11"],
    loss={
        "loss_if_1h_late": "yes",
        "loss_if_15min_late": "yes",
        "loss_if_1min_late": "no",
    },
    q3={"duplicates_ok": "no", "loss_ok": "no"},
    triggers={
        "state": "yes",
        "event_time_windows": "yes",
        "multi_stream_join": "yes",
        "shared_cleaning": "no",
    },
    readers={
        "live_dashboard": "yes",
        "external_api": "no",
        "historical": "no",
        "downstream_service": "no",
        "one_table_live_and_history": "no",
    },
    other={
        "recompute_range_30_days_or_less": "no",
        "on_call": "yes",
        "replaces_existing_pipeline": "no",
    },
)
S2 = answers(
    ["C3"],
    loss={"loss_if_1h_late": "no"},
    q3={"duplicates_ok": "yes", "loss_ok": "no"},
    triggers={
        "state": "no",
        "event_time_windows": "no",
        "multi_stream_join": "no",
        "shared_cleaning": "no",
    },
    readers={
        "live_dashboard": "no",
        "external_api": "no",
        "historical": "yes",
        "downstream_service": "no",
        "one_table_live_and_history": "no",
    },
    other={"on_call": "no", "replaces_existing_pipeline": "no"},
)
S3 = answers(
    ["C2", "C10"],
    loss={
        "loss_if_1h_late": "yes",
        "loss_if_15min_late": "yes",
        "loss_if_1min_late": "yes",
    },
    q3={"duplicates_ok": "no", "loss_ok": "no"},
    triggers={
        "state": "no",
        "event_time_windows": "no",
        "multi_stream_join": "no",
        "shared_cleaning": "no",
    },
    readers={
        "live_dashboard": "no",
        "external_api": "no",
        "historical": "no",
        "downstream_service": "yes",
        "one_table_live_and_history": "no",
    },
    other={
        "recompute_range_30_days_or_less": "yes",
        "on_call": "yes",
        "replaces_existing_pipeline": "no",
    },
)


class Scenarios(unittest.TestCase):
    def test_answers_are_valid(self):
        for a in (S1, S2, S3):
            self.assertEqual(design.validate(a), [])

    def test_s1_dashboard(self):
        d = design.decide(S1)
        self.assertEqual(d["q1"], "1min")
        self.assertEqual(d["pattern"], "C")
        self.assertEqual({p for p, f in d["fails"].items() if f}, {"D"})
        self.assertIn("pattern conflict between cases", d["notes"])
        self.assertTrue(
            result(d, "Delivery semantics")[0].startswith("exactly-once chain")
        )
        self.assertEqual(result(d, "Deployment form"), ["separate processing cluster"])
        self.assertEqual(
            result(d, "Backfill strategy"), ["batch recompute and overwrite"]
        )
        self.assertTrue(result(d, "Serving layer")[0].startswith("row 1"))

    def test_s1_with_c14_is_unchanged(self):
        a = design.build_template()
        a.update({k: v for k, v in S1.items()})
        a["cases"] = {
            **S1["cases"],
            "C14": {"q": "", "answer": "yes", "evidence": "user"},
        }
        d = design.decide(a)
        self.assertEqual(d["pattern"], "C")

    def test_s2_clickstream(self):
        d = design.decide(S2)
        self.assertEqual(d["q1"], "1h+")
        self.assertEqual(d["pattern"], "D")
        self.assertFalse(any(d["fails"].values()))
        self.assertTrue(result(d, "Log layer")[0].startswith("not needed"))
        self.assertTrue(result(d, "Delivery semantics")[0].startswith("at-least-once"))
        self.assertEqual(
            result(d, "Deployment form"), ["not applicable (no processing layer)"]
        )
        self.assertEqual(
            result(d, "Backfill strategy"), ["re-run the ingest for the range"]
        )
        self.assertTrue(result(d, "Serving layer")[0].startswith("row 3"))

    def test_s3_outbox(self):
        d = design.decide(S3)
        self.assertEqual(d["q1"], "1s")
        self.assertEqual(d["pattern"], "C")
        self.assertEqual({p for p, f in d["fails"].items() if f}, {"D"})
        self.assertIn("processing step omitted (P2)", d["notes"])
        self.assertNotIn("pattern conflict between cases", d["notes"])
        self.assertEqual(
            result(d, "Delivery semantics"),
            ["at-least-once + idempotent sink keyed by a natural key"],
        )
        self.assertTrue(result(d, "Backfill strategy")[0].startswith("replay the log"))
        self.assertTrue(result(d, "Serving layer")[0].startswith("row 5"))

    def test_s3_with_c10_only(self):
        a = dict(S3)
        a["cases"] = {k: dict(v) for k, v in S3["cases"].items()}
        a["cases"]["C2"].update(answer="no", evidence="")
        d = design.decide(a)
        self.assertEqual(d["pattern"], "C")


class Rules(unittest.TestCase):
    def test_q1_unknown_stops(self):
        a = answers(
            ["C1"], loss={"loss_if_1h_late": "yes", "loss_if_15min_late": "unknown"}
        )
        self.assertEqual(design.decide(a)["q1"], "UNKNOWN")

    def test_missing_evidence_is_rejected(self):
        a = answers(["C1"], loss={"loss_if_1h_late": "no"})
        a["loss"]["loss_if_1h_late"]["evidence"] = ""
        self.assertTrue(any("needs evidence" in e for e in design.validate(a)))

    def test_bad_answer_is_rejected(self):
        a = answers(["C1"], loss={"loss_if_1h_late": "no"})
        a["q3"]["duplicates_ok"]["answer"] = "maybe"
        self.assertTrue(design.validate(a))

    def test_no_oncall_streaming_b_uses_managed(self):
        a = answers(
            ["C1"],
            loss={
                "loss_if_1h_late": "yes",
                "loss_if_15min_late": "yes",
                "loss_if_1min_late": "no",
            },
            q3={"duplicates_ok": "yes", "loss_ok": "no"},
            triggers={"state": "yes"},
            other={"on_call": "no"},
        )
        d = design.decide(a)
        self.assertEqual(d["pattern"], "B")
        self.assertEqual(result(d, "Deployment form"), ["managed processing service"])

    def test_recommended_pattern_can_fail_q1(self):
        a = answers(
            ["C3"],
            loss={
                "loss_if_1h_late": "yes",
                "loss_if_15min_late": "yes",
                "loss_if_1min_late": "no",
            },
            q3={"duplicates_ok": "yes", "loss_ok": "no"},
        )
        d = design.decide(a)
        self.assertEqual(d["pattern"], "D")
        self.assertIn("recommended pattern fails Q1", d["notes"])

    def test_one_table_row_4_replaces_1_and_3(self):
        a = answers(
            ["C1"],
            loss={"loss_if_1h_late": "no"},
            readers={
                "live_dashboard": "yes",
                "historical": "yes",
                "one_table_live_and_history": "yes",
            },
        )
        rows = result(design.decide(a), "Serving layer")
        self.assertEqual(len(rows), 1)
        self.assertTrue(rows[0].startswith("row 4"))

    def test_render_runs(self):
        text = design.render(design.decide(S1))
        self.assertIn("| C (recommended) | A | B | D | E | F |", text)
        self.assertIn("| Meets Q1? | yes | yes | yes | fails Q1 | yes | yes |", text)


if __name__ == "__main__":
    unittest.main()
