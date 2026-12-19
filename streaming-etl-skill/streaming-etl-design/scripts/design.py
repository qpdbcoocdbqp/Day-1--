"""Compute the design decisions for a new streaming pipeline from yes/no answers.

The LLM never decides from tables. It answers binary questions about the user's
requirements; this script computes mode, layers, pattern, delivery plan,
deployment form, backfill strategy, rollout steps, and the comparison of all patterns.

Usage (run from the streaming-etl-design folder):
  python -I scripts/design.py template              # writes a new answers file, prints its path
  python -I scripts/design.py decide <answers.json>  # prints the computed report sections

The skill never asks the user anything. A missing answer gets a conservative
default, listed under "Assumptions" with a check that can be run later.

Exit codes: 0 ok; 2 invalid answers (fix the listed items and rerun);
3 the computed result failed its own self-check (printed; fix the answers and rerun);
5 the full computed file could not be written (check the --full path).
Standard library only; Python 3.11+.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import tempfile
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "streaming-etl-kb" / "lib"))

import kbdata  # noqa: E402

from kbdata import ANSWERS, answer_of, evidence_of  # noqa: E402

QUESTIONS = {
    "loss": {
        "loss_if_1h_late": "Q1: Is anything lost if the result is 1 hour late?",
        "loss_if_15min_late": "Q1: Is anything lost if the result is 15 minutes late?",
        "loss_if_1min_late": "Q1: Is anything lost if the result is 1 minute late?",
    },
    "q3": {
        "duplicates_ok": "Q3: Are duplicate results acceptable?",
        "loss_ok": "Q3: Is a small loss of records acceptable?",
    },
    "triggers": {
        "state": "Q5: Does the transform need state (window aggregation, dedup with memory, pattern detection)?",
        "event_time_windows": "Q5: Does it need event-time windows?",
        "multi_stream_join": "Q5: Does it join two or more streams or tables?",
        "shared_cleaning": "Q5: Must data be cleaned before several consumers share it?",
    },
    "readers": {
        "live_dashboard": "Q2: Does a live dashboard or high-concurrency analytics query read the result?",
        "external_api": "Q2: Does an external API or application with fixed queries read the result?",
        "historical": "Q2: Do people or jobs query the stored history (historical analysis, analyst queries, reports, "
        "model training)? A recomputation alone does not count; that is Q6.",
        "downstream_service": "Q2: Does a downstream service or alert consume each event?",
        "one_table_live_and_history": "Q2: Must ONE table serve both the live readers and the history readers?",
    },
    "other": {
        "recompute_range_30_days_or_less": "Q6: Is the largest recomputation range 30 days or less?",
        "on_call": "Q7: Is anyone on call?",
        "replaces_existing_pipeline": "Does the user's message name an existing pipeline that this design replaces?",
    },
}
FAILS_Q1 = {"minutes": {"1s", "1min"}}
# Conservative defaults used when the request does not say. Each one has a check.
DEFAULTS = {
    "q1": (
        "Q1: how late a result may be is not known",
        "1min (continuous streaming)",
        "Run the freshness probe (P21) and the SLO below; if nobody acts on a 15-minute-old "
        "result after one month, move to micro-batch (cheaper).",
    ),
    "q3": (
        "Q3: duplicates and loss tolerance not known",
        "no duplicates and no loss (exactly-once chain)",
        "Reconcile source and destination counts (completeness SLO); relax only if a reader "
        "shows duplicates or small loss do not matter.",
    ),
    "q5": (
        "Q5: transform type not known",
        "no processing layer",
        "Compare a sample of outputs with the raw input; add a processing layer only if the "
        "comparison shows state, windows or joins are needed.",
    ),
    "q2": (
        "Q2: who reads the result is not known",
        "open table format (row 3): history, shared, replaceable",
        "List the first real readers after launch and add a serving store only for a reader "
        "whose query latency is missed.",
    ),
    "q6": (
        "Q6: recomputation range not known",
        "30 days or less (replay the log)",
        "Set log retention to at least the longest recompute range measured in the first "
        "quarter; test one replay into a shadow target before go-live (G2).",
    ),
    "q7": (
        "Q7: nobody is known to be on call",
        "no on-call: stateful parts are managed services",
        "Name one person who can restore from a snapshot at 3 a.m. (P22); if that person "
        "exists, a self-run cluster becomes possible.",
    ),
    "pattern": (
        "No matched case gives a pattern",
        "A (no processing) or B (processing)",
        "Compare the design output with a batch recompute of one day (acceptance in section 6).",
    ),
}
SERVING_ROWS = {
    1: "live analytics store (columnar, continuous ingest, upsert or dedup)",
    2: "pre-built indexes or pre-aggregation for fixed query paths",
    3: "open table format (history, shared, recomputation)",
    4: "hot tier + open-format cold tier merged at query time",
    5: "no store: each service reads the log with its own consumer group",
}


def q(question: str) -> dict:
    return {"q": question, "answer": "", "evidence": ""}


def build_template() -> dict:
    cases = kbdata.load_cases()
    out = {
        "_instructions": (
            "Answer every 'answer' with yes, no, or unknown. Every yes or no needs evidence: "
            "'user: <short quote>' or a file:line. If the user did not say it, answer unknown. Do not change any 'q'."
        ),
        "cases": {
            cid: q(f"Does a step of the requested pipeline match: {c['scenario']}")
            for cid, c in cases.items()
        },
    }
    for section, items in QUESTIONS.items():
        out[section] = {k: q(v) for k, v in items.items()}
    return out


def validate(a: dict) -> list[str]:
    errors = []
    for section in ("cases", *QUESTIONS):
        if section not in a:
            errors.append(f"missing section {section!r}; start again from 'template'")
    if errors:
        return errors
    for section in ("cases", *QUESTIONS):
        for key, item in a[section].items():
            ans = answer_of(item)
            if ans not in ANSWERS:
                errors.append(
                    f"{section}.{key}: answer must be yes, no, or unknown (got {ans!r})"
                )
            elif section == "cases" and ans == "no":
                continue
            elif ans in ("yes", "no") and not evidence_of(item):
                errors.append(f"{section}.{key}: answer {ans!r} needs evidence")
    return errors


def ans(a: dict, section: str, key: str) -> str:
    return answer_of(a[section].get(key, {}))


def cnum(cid: str) -> int:
    return int(cid[1:])


def decide(a: dict) -> dict:
    cases = kbdata.load_cases()
    patterns = kbdata.load_patterns()
    d: dict = {"rows": [], "notes": [], "assumed": [], "unknown": [], "plain": []}

    def row(decision: str, result: str, rule: str) -> None:
        d["rows"].append((decision, result, rule))

    def assume(key: str, extra: str = "") -> None:
        what, default, verify = DEFAULTS[key]
        d["assumed"].append((what + extra, default, verify))

    # Q1 and mode (design-rules.md §1)
    q1 = "1s"
    for key, bucket in (
        ("loss_if_1h_late", "1h+"),
        ("loss_if_15min_late", "15min"),
        ("loss_if_1min_late", "1min"),
    ):
        v = ans(a, "loss", key)
        if v == "no":
            q1 = bucket
            break
        if v != "yes":
            q1 = "UNKNOWN"
            break
    if q1 == "UNKNOWN":
        q1 = "1min"
        assume("q1")
    d["q1"] = q1
    mode = {
        "1h+": "scheduled batch",
        "15min": "micro-batch",
        "1min": "continuous streaming",
        "1s": "continuous streaming with at-least-once + idempotent writes",
    }[q1]
    streaming = q1 in ("1min", "1s")
    row("Q1", q1, "loss questions: largest delay with no loss")
    row("Processing mode", mode, f"design-rules.md §1, row Q1 = {q1}")

    # layers
    row(
        "Log layer",
        "needed"
        if streaming
        else "not needed; ingest: the source writes files to the landing "
        "area, or a scheduled job reads the source",
        "design-rules.md §2 (needed only in streaming mode)",
    )
    fired = [k for k in QUESTIONS["triggers"] if ans(a, "triggers", k) == "yes"]
    unknown_t = [k for k in QUESTIONS["triggers"] if ans(a, "triggers", k) == "unknown"]
    processing = bool(fired)
    if fired:
        row(
            "Processing layer",
            "needed; trigger: " + ", ".join(fired),
            "design-rules.md §3 trigger list",
        )
    else:
        row(
            "Processing layer",
            "not needed (trigger: none)",
            "design-rules.md §3 trigger list",
        )
        if unknown_t:
            assume("q5", " (" + ", ".join(unknown_t) + ")")

    rows_used = []
    if ans(a, "readers", "one_table_live_and_history") == "yes":
        rows_used.append(4)
    for key, n in (
        ("live_dashboard", 1),
        ("external_api", 2),
        ("historical", 3),
        ("downstream_service", 5),
    ):
        if ans(a, "readers", key) == "yes" and not (4 in rows_used and n in (1, 3)):
            rows_used.append(n)
    rows_used.sort()
    if rows_used:
        for n in rows_used:
            row(
                "Serving layer",
                f"row {n}: {SERVING_ROWS[n]}",
                "design-rules.md §4 reader-type list",
            )
    else:
        rows_used = [3]
        row(
            "Serving layer",
            f"row 3: {SERVING_ROWS[3]}",
            "design-rules.md §4: no reader answered yes, default row 3",
        )
        if any(
            ans(a, "readers", k) != "no"
            for k in ("live_dashboard", "external_api", "historical", "downstream_service", "one_table_live_and_history")
        ):
            assume("q2")

    # pattern (design-rules.md §6)
    matched = sorted(
        (c for c, v in a["cases"].items() if answer_of(v) == "yes"), key=cnum
    )
    d["matched"] = matched
    with_lists = [c for c in matched if cases[c]["patterns"]]
    row("Matched cases", ", ".join(matched) or "none", "cases.md, How to match cases")
    candidate = None
    if with_lists:
        first = with_lists[0]
        candidate = next(
            (
                p
                for p in cases[first]["patterns"]
                if all(p in cases[c]["patterns"] for c in with_lists[1:])
            ),
            None,
        )
    if not with_lists:
        candidate = "B" if processing else "A"
        step2 = f"step 1: no matched case with a pattern list, default {candidate}"
        assume("pattern")
    elif candidate:
        step2 = f"step 2: first pattern of {first} common to all matched cases"
    else:
        top = sorted(with_lists, key=lambda c: (-cases[c]["rank"], cnum(c)))[0]
        candidate = cases[top]["patterns"][0]
        step2 = f"step 2: no common pattern; highest sensitivity case {top} ({cases[top]['sensitivity']})"
        d["notes"].append("pattern conflict between cases")
    steps = [step2 + f" -> {candidate}"]
    if not streaming and candidate != "D":
        candidate = "D"
        steps.append("override 3.1: batch or micro-batch -> D")
    if not processing and candidate == "B":
        candidate = "A"
        steps.append("override 3.2: no processing layer, B -> A")
    elif not processing and candidate in ("C", "F"):
        d["notes"].append("processing step omitted (P2)")
        steps.append(
            f"override 3.2: no processing layer, keep {candidate}, processing step omitted"
        )
    if ans(a, "other", "on_call") in ("no", "unknown") and candidate in ("B", "C", "F"):
        d["notes"].append("no on-call: the stateful parts must be managed services")
        steps.append("override 3.3: no on-call -> managed services")
    d["pattern"] = candidate
    row(
        "Pattern",
        f"{candidate} ({patterns[candidate]['name']})",
        "design-rules.md §6 " + "; ".join(steps),
    )

    def fails(p: str) -> bool:
        return q1 in FAILS_Q1.get(patterns[p]["profile"]["Latency"], set())

    d["fails"] = {p: fails(p) for p in patterns}
    if fails(candidate):
        d["notes"].append("recommended pattern fails Q1")

    # delivery (design SKILL.md D6)
    dup, loss = ans(a, "q3", "duplicates_ok"), ans(a, "q3", "loss_ok")
    if dup == "no" and loss == "no" and q1 == "1s":
        plan, rule = (
            "at-least-once + idempotent sink keyed by a natural key",
            "design-rules.md §9 Delivery plan row 1 (no dup, no loss, 1s; P10)",
        )
    elif dup == "no" and loss == "no":
        plan, rule = (
            (
                "exactly-once chain: replayable source + durable progress + transactional or idempotent "
                "sink; readers read committed data only"
            ),
            "design-rules.md §9 Delivery plan row 2 (no dup, no loss; P6)",
        )
    elif dup == "yes":
        plan, rule = (
            "at-least-once; idempotent sink still recommended",
            "design-rules.md §9 Delivery plan row 3 (duplicates OK; P7)",
        )
    elif dup == "no" and loss == "yes":
        plan, rule = (
            "at-least-once + idempotent sink",
            "design-rules.md §9 Delivery plan row 4 (loss OK; P7)",
        )
    else:
        plan, rule = (
            "exactly-once chain (Q3 unknown)",
            "design-rules.md §9 Delivery plan row 5 (Q3 unknown)",
        )
        assume("q3")
    row("Delivery semantics", plan, rule)

    # deployment form (design-rules.md §3)
    if processing:
        oncall = ans(a, "other", "on_call")
        if candidate == "E":
            form, rule = (
                "streaming database",
                "design-rules.md §3 deployment row 1 (pattern E)",
            )
        elif oncall in ("no", "unknown"):
            form, rule = (
                "managed processing service",
                "design-rules.md §3 deployment row 2 (no on-call"
                + (", assumed)" if oncall == "unknown" else ")"),
            )
        else:
            form, rule = (
                "separate processing cluster",
                "design-rules.md §3 deployment row 3 (otherwise)",
            )
        if oncall == "unknown" and candidate != "E":
            assume("q7")
        row("Deployment form", form, rule)
    else:
        row("Deployment form", "not applicable (no processing layer)", "design-rules.md §3")

    # backfill (design SKILL.md D7)
    q6 = ans(a, "other", "recompute_range_30_days_or_less")
    if streaming and q6 in ("yes", "unknown"):
        bf, rule = (
            "replay the log (log retention >= Q6 range)",
            "design-rules.md §8 Backfill choice rule 1 (log layer, range <= 30 days or unknown)",
        )
        if q6 == "unknown":
            assume("q6")
    elif not streaming and not processing:
        bf, rule = (
            "re-run the ingest for the range",
            "design-rules.md §8 Backfill choice rule 2 (no log layer, no processing layer)",
        )
    elif 3 in rows_used or 4 in rows_used:
        bf, rule = (
            "streaming logic on the history table",
            "design-rules.md §8 Backfill choice rule 3 (open table format in serving)",
        )
    else:
        bf, rule = (
            "batch recompute and overwrite",
            "design-rules.md §8 Backfill choice rule 4 (otherwise)",
        )
    row("Backfill strategy", bf, rule)

    rollout = (
        "R1-R4" if ans(a, "other", "replaces_existing_pipeline") == "yes" else "G1-G3"
    )
    row(
        "Rollout steps",
        rollout,
        "SKILL.md D8 (R if the user named a pipeline being replaced, else G)",
    )

    d["profiles"] = {p: patterns[p]["profile"] for p in patterns}
    d["plain"] = plain_summary(d, q1, plan, form if processing else None, rows_used, bf)
    d["checks"] = self_check(d)
    d["unknown"] += [
        f"{s}.{k}" for s in QUESTIONS for k in QUESTIONS[s] if ans(a, s, k) == "unknown"
    ]
    return d


PLAIN_MODE = {
    "1h+": "Results are ready within about an hour; the work runs on a schedule.",
    "15min": "Results are ready within about 15 minutes; the work runs in small scheduled batches.",
    "1min": "Results are ready within about one minute; the work runs all the time.",
    "1s": "Results are ready within seconds; the work runs all the time.",
}
PLAIN_SERVING = {
    1: "A fast database answers the dashboard.",
    2: "Pre-computed tables answer fixed queries from an application or API.",
    3: "All history is kept in open files that any tool can read.",
    4: "One table serves both live and history readers.",
    5: "Other services (alerts, notifications) read the event stream directly.",
}


def plain_summary(d, q1, plan, form, rows_used, backfill) -> list[str]:
    out = [PLAIN_MODE[q1]]
    if plan.startswith("at-least-once"):
        out.append("A record that arrives twice leaves the stored result unchanged.")
    else:
        out.append("Each record counts exactly once; results show after a short extra wait.")
    if form:
        out.append(
            {
                "managed processing service": "A provider runs the processing servers; the team does not.",
                "separate processing cluster": "The team runs its own processing servers; someone must be able to operate them.",
                "streaming database": "A streaming database holds the results; there is no separate processing server.",
            }[form]
        )
    out += [PLAIN_SERVING[n] for n in rows_used]
    out.append(
        "If a past result must be fixed, the stream is re-read from the stored events."
        if backfill.startswith("replay")
        else "If a past result must be fixed, it is recomputed in a separate copy and then swapped in."
    )
    if d["assumed"]:
        out.append(
            f"{len(d['assumed'])} thing(s) the request did not say were assumed; each has a check below."
        )
    return out


def self_check(d: dict) -> list[tuple[str, bool]]:
    rows = {name: result for name, result, _ in d["rows"]}
    streaming = d["q1"] in ("1min", "1s")
    return [
        ("no decision is UNKNOWN", not any("UNKNOWN" in r for r in rows.values())),
        ("a recommended pattern exists", d.get("pattern") is not None),
        (
            "log layer matches the processing mode",
            streaming == (rows.get("Log layer") == "needed"),
        ),
        (
            "recommended pattern meets Q1, or its failure is written in the Notes",
            not d["fails"].get(d.get("pattern"), True)
            or "recommended pattern fails Q1" in d["notes"],
        ),
        ("every assumption has a check", all(v for _, _, v in d["assumed"])),
        ("a backfill strategy is named", "Backfill strategy" in rows),
    ]


def cell(text: str) -> str:
    return re.sub(r"\s+", " ", str(text)).replace("|", "\\|")


def render(d: dict) -> str:
    out = [
        "<!-- computed by streaming-etl-design/scripts/design.py; copy unchanged -->",
        "",
        "### In plain words (report section 0; translate, keep numbers and IDs)",
        "",
        *[f"- {x}" for x in d["plain"]],
        "",
        "### Decisions (report section 2)",
        "",
        "| Decision | Result | Rule |",
        "|---|---|---|",
    ]
    out += [f"| {cell(x)} | {cell(y)} | {cell(z)} |" for x, y, z in d["rows"]]
    out += ["", "Notes: " + ("; ".join(d["notes"]) if d["notes"] else "none")]
    if d.get("profiles"):
        cols = [d["pattern"]] + [p for p in d["profiles"] if p != d["pattern"]]
        heads = [f"{d['pattern']} (recommended)"] + cols[1:]
        out += [
            "",
            "### Comparison of all patterns (report section 5)",
            "",
            "| | " + " | ".join(heads) + " |",
            "|---|" + "---|" * len(cols),
        ]
        for field in (
            "Latency",
            "Run cost",
            "Correctness effort",
            "Operations burden",
            "Flexibility",
        ):
            out.append(
                f"| {field} | "
                + " | ".join(d["profiles"][p][field] for p in cols)
                + " |"
            )
        out.append(
            "| Meets Q1? | "
            + " | ".join("fails Q1" if d["fails"][p] else "yes" for p in cols)
            + " |"
        )
    out += ["", "### Assumptions and their checks (report section 8)", ""]
    if d["assumed"]:
        out += ["| Not known | Assumed | Check |", "|---|---|---|"]
        out += [f"| {cell(w)} | {cell(x)} | {cell(v)} |" for w, x, v in d["assumed"]]
    else:
        out.append("None.")
    out += ["", "### UNKNOWN inputs (report section 8)", ""]
    out += [f"- {x}" for x in d["unknown"]] or ["None."]
    out += ["", "### Self-check (report section 8)", ""]
    out += [f"- [{'ok' if ok else 'FAIL'}] {name}" for name, ok in d["checks"]]
    return "\n".join(out) + "\n"


BLOCKS = {
    "decisions": "### Decisions",
    "comparison": "### Comparison",
    "assumptions": "### Assumptions",
    "unknown": "### UNKNOWN inputs",
    "self_check": "### Self-check",
}
SHOWN = ("### In plain words", "### Decisions", "### Assumptions", "### Self-check")


def split_blocks(text: str) -> dict[str, str]:
    """Cut the computed text at its '### ' headings."""
    return {
        x.splitlines()[0]: x.strip() for x in re.split(r"(?m)^(?=### )", text) if x.startswith("### ")
    }


def short_view(text: str, full: Path) -> str:
    """What the model reads: plain words, decisions, assumptions, self-check."""
    parts = split_blocks(text)
    keep = [v for h, v in parts.items() if h.startswith(SHOWN)]
    return "\n\n".join(keep) + f"\n\nFull computed text: {full}\n"


def assemble(head: Path, computed: Path, out: Path) -> list[str]:
    """Replace {{name}} markers in the hand-written head with computed blocks."""
    parts = split_blocks(computed.read_text(encoding="utf-8"))
    blocks = {
        k: next((v for h, v in parts.items() if h.startswith(pre)), "")
        for k, pre in BLOCKS.items()
    }
    body = head.read_text(encoding="utf-8")
    errs = [f"unknown marker {{{{{m}}}}}" for m in re.findall(r"\{\{(\w+)\}\}", body) if m not in blocks]
    errs += [f"computed file has no block for {{{{{k}}}}}" for k, v in blocks.items() if not v]
    errs += [f"marker missing: {{{{{k}}}}}" for k in blocks if "{{" + k + "}}" not in body]
    if errs:
        return errs
    for k, v in blocks.items():
        body = body.replace("{{" + k + "}}", v)
    out.write_text(body, encoding="utf-8")
    return []


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    t = sub.add_parser("template", help="write a new answers file")
    t.add_argument(
        "--out", type=Path, help="default: a new file in the system temp folder"
    )
    s = sub.add_parser(
        "decide", help="compute the report sections from an answers file"
    )
    s.add_argument("answers", type=Path)
    s.add_argument("--full", type=Path, help="also write the full computed text here")
    m = sub.add_parser("assemble", help="merge computed blocks into the hand-written report")
    m.add_argument("head", type=Path, help="report with {{block}} markers")
    m.add_argument("computed", type=Path, help="file written by decide")
    m.add_argument("out", type=Path)
    args = p.parse_args(argv)

    if args.cmd == "template":
        out = args.out or Path(tempfile.gettempdir()) / "streaming-etl-design" / (
            f"answers-{datetime.now():%Y%m%d-%H%M%S}.json"
        )
        if out.exists():
            p.error(f"{out} already exists; choose another --out")
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(
            json.dumps(build_template(), indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        print(out)
        return 0

    if args.cmd == "assemble":
        errs = assemble(args.head, args.computed, args.out)
        for e in errs:
            print(e, file=sys.stderr)
        if not errs:
            print(args.out)
        return 2 if errs else 0

    try:
        answers = json.loads(args.answers.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"cannot read {args.answers}: {exc}", file=sys.stderr)
        return 2
    errors = validate(answers)
    if errors:
        print("Invalid answers; fix these and rerun:", file=sys.stderr)
        for e in errors:
            print(f"- {e}", file=sys.stderr)
        return 2
    d = decide(answers)
    text = render(d)
    full = args.full or args.answers.with_suffix(".computed.md")
    try:
        full.write_text(text, encoding="utf-8")
    except OSError as exc:
        print(f"cannot write {full}: {exc}", file=sys.stderr)
        return 5
    print(short_view(text, full), end="")
    return 0 if all(ok for _, ok in d["checks"]) else 3


if __name__ == "__main__":
    sys.exit(main())
