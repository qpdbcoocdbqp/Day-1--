"""Grade an LLM-written answers file against the eval answer keys. Pass/fail is computed, not judged.

Usage (from the streaming-etl-skill folder):
  python -I tests/grade_eval.py kafka-flink <assess answers.json>
  python -I tests/grade_eval.py S1|S2|S3 <design answers.json>

Prints one PASS/FAIL line per decisive answer and per computed result. Exit 0 only if all pass.
The keys mirror tests/evals/assess-kafka-flink.md and tests/evals/design-scenarios.md.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load(name: str, rel: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


DESIGN_KEYS = {
    "S1": {
        "cases_yes": {"C1", "C2", "C4", "C11"},
        "cases_optional": {"C14"},
        "answers": {
            ("loss", "loss_if_1h_late"): "yes",
            ("loss", "loss_if_15min_late"): "yes",
            ("loss", "loss_if_1min_late"): "no",
            ("q3", "duplicates_ok"): "no",
            ("q3", "loss_ok"): "no",
            ("triggers", "state"): "yes",
            ("readers", "live_dashboard"): "yes",
            ("readers", "historical"): ("no", "unknown"),
            ("readers", "one_table_live_and_history"): ("no", "unknown"),
            ("other", "recompute_range_30_days_or_less"): "no",
            ("other", "on_call"): "yes",
        },
        "decisions": {"q1": "1min", "pattern": "C"},
    },
    "S2": {
        "cases_yes": {"C3"},
        "cases_optional": set(),
        "answers": {
            ("loss", "loss_if_1h_late"): "no",
            ("q3", "duplicates_ok"): "yes",
            ("triggers", "state"): "no",
            ("triggers", "event_time_windows"): "no",
            ("triggers", "multi_stream_join"): "no",
            ("triggers", "shared_cleaning"): "no",
            ("readers", "live_dashboard"): ("no", "unknown"),
            ("readers", "historical"): "yes",
        },
        "decisions": {"q1": "1h+", "pattern": "D"},
    },
    "S3": {
        "cases_yes": {"C10"},
        "cases_optional": {"C2"},
        "answers": {
            ("loss", "loss_if_1h_late"): "yes",
            ("loss", "loss_if_15min_late"): "yes",
            ("loss", "loss_if_1min_late"): "yes",
            ("q3", "duplicates_ok"): "no",
            ("q3", "loss_ok"): "no",
            ("triggers", "state"): "no",
            ("triggers", "event_time_windows"): "no",
            ("triggers", "multi_stream_join"): "no",
            ("triggers", "shared_cleaning"): "no",
            ("readers", "downstream_service"): "yes",
            ("other", "recompute_range_30_days_or_less"): "yes",
        },
        "decisions": {"q1": "1s", "pattern": "C"},
    },
}

ASSESS_CHECKS = {
    "COR-1": "yes", "TIM-1": "yes", "TIM-2a": "no", "TIM-2b": "yes", "REC-1": "yes", "REC-2a": "no",
    "OBS-1": "yes", "OBS-2a": "no", "DQ-1": "no", "EVO-1": "no", "CST-0": "no",
}  # fmt: skip
ASSESS_SCORES = {"correctness": 1, "time": 1, "recoverability": 1, "observability": 1, "data_quality": 0,
                 "evolvability": 0, "cost": "UNKNOWN"}  # fmt: skip


def line(ok: bool, what: str, got: object, want: object) -> bool:
    print(f"{'PASS' if ok else 'FAIL'}  {what}: got {got!r}, want {want!r}")
    return ok


def grade_design(key: str, a: dict) -> bool:
    design = load("design", "streaming-etl-design/scripts/design.py")
    k = DESIGN_KEYS[key]
    oks = []
    errors = design.validate(a)
    oks.append(line(not errors, "answers file valid", errors[:3], []))
    yes = {c for c, v in a.get("cases", {}).items() if design.answer_of(v) == "yes"}
    oks.append(
        line(
            k["cases_yes"] <= yes <= k["cases_yes"] | k["cases_optional"],
            "cases answered yes",
            sorted(yes),
            sorted(k["cases_yes"]),
        )
    )
    for (section, name), want in k["answers"].items():
        got = design.answer_of(a.get(section, {}).get(name, {}))
        ok = got in want if isinstance(want, tuple) else got == want
        oks.append(line(ok, f"{section}.{name}", got, want))
    if not errors:
        d = design.decide(a)
        for name, want in k["decisions"].items():
            oks.append(line(d.get(name) == want, f"computed {name}", d.get(name), want))
    return all(oks)


def grade_assess(a: dict) -> bool:
    assess = load("assess", "streaming-etl-assess/scripts/assess.py")
    oks = []
    errors = assess.validate(a)
    oks.append(line(not errors, "answers file valid", errors[:3], []))
    for cid, want in ASSESS_CHECKS.items():
        got = assess.answer_of(a.get("checks", {}).get(cid, {}))
        oks.append(line(got == want, f"checks.{cid}", got, want))
    oks.append(
        line(
            assess.answer_of(a.get("patterns", {}).get("B", {})) == "yes",
            "patterns.B",
            assess.answer_of(a.get("patterns", {}).get("B", {})),
            "yes",
        )
    )
    oks.append(
        line(
            assess.answer_of(a.get("principles", {}).get("P2", {})) == "yes",
            "principles.P2",
            assess.answer_of(a.get("principles", {}).get("P2", {})),
            "yes",
        )
    )
    segs = a.get("segments", [])

    def find(pred):
        return next((s for s in segs if pred(s.get("name", "").lower())), None)

    druid = find(lambda n: "druid" in n.split("->")[-1])
    flink = find(lambda n: "flink" in n.split("->")[-1])
    for seg, field, want, label in (
        (druid, "reads_committed_only", "yes", "Druid segment"),
        (flink, "loses_records_on_failure", "yes", "Flink segment"),
    ):
        got = assess.answer_of(seg.get(field, {})) if seg else "(segment missing)"
        oks.append(line(got == want, f"{label}.{field}", got, want))
    if not errors:
        r = assess.compute(a)
        for dim, want in ASSESS_SCORES.items():
            oks.append(
                line(
                    r["scores"][dim] == want,
                    f"computed score {dim}",
                    r["scores"][dim],
                    want,
                )
            )
        first = r["fixes"][0]["dimension"] if r["fixes"] else None
        oks.append(
            line(
                first == "Data quality",
                "computed fix #1 dimension",
                first,
                "Data quality",
            )
        )
        oks.append(
            line(
                r["arch_reasons"] == [],
                "computed architecture note",
                r["arch_reasons"],
                [],
            )
        )
    return all(oks)


def main() -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    if len(sys.argv) != 3 or sys.argv[1] not in ("kafka-flink", *DESIGN_KEYS):
        print(__doc__)
        return 2
    a = json.loads(Path(sys.argv[2]).read_text(encoding="utf-8"))
    ok = (
        grade_assess(a)
        if sys.argv[1] == "kafka-flink"
        else grade_design(sys.argv[1], a)
    )
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
