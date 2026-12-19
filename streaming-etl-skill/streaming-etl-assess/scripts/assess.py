"""Compute an assessment of a streaming pipeline from yes/no answers.

The LLM never scores. It answers binary questions with evidence in an answers file; this
script computes segment guarantees, maturity scores, severities, fix order, and the
architecture note. The checks, principle map and tie order are data in
../streaming-etl-kb/rubric.json; the rules that use them are:

Segment guarantee (five answers per segment): a failure that skips records, input not
replayable, or position not durable -> at-most-once; any unknown -> UNKNOWN; atomic output
and committed reads (or n/a) -> exactly-once; otherwise at-least-once. End-to-end = weakest
segment (at-most-once < UNKNOWN < at-least-once < exactly-once).

Dimension score (levels 1-3, each a list of yes/no checks):
  1. Gate (time, cost only): no -> the gate's if_no value (N/A or UNKNOWN); unknown -> UNKNOWN.
  2. Score = highest level whose checks are all yes, every lower level also all yes.
  3. At the first level not all yes: any no -> previous level (0 at level 1);
     only unknown -> UNKNOWN at level 1, else previous level + "level N UNKNOWN".

Fixes: every principle answered no, every present mistake of a matched case (it belongs
to the first principle of its case), and every level-1 check answered no in a dimension that
scored 0 (so a zero score always has a fix; skipped when a violated principle or present mistake of that dimension already gives one). Groups: 1 = dimension scored 0; 2 = correctness or
recoverability scored 1; 3 = other dimensions scored 1-2, lowest first; 4 = principle not in
the map. Inside a group: tie order, then principle number, principles before mistakes.
Dimensions scored 3, UNKNOWN or N/A give no fix; those go to Open questions.
Severity: High = P6/P7 or dimension scored 0; Medium = dimension scored 1 or not in map; else Low.

Architecture note ("run streaming-etl-design") if any holds: Q1 needs a slower mode than the
pipeline runs; P2 is no and a pass-through component is cited; the current pattern (or none)
is not in the pattern list of any matched case.

Usage (run from the streaming-etl-assess folder):
  python -I scripts/assess.py template            # writes a new answers file, prints its path
  python -I scripts/assess.py score <answers.json> # prints the computed report sections

Exit codes: 0 ok; 2 invalid answers (fix the listed items and rerun);
3 computed, but some fixes have no text yet (fill "fixes" and rerun);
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

MODE_RANK = {"scheduled batch": 0, "micro-batch": 1, "continuous streaming": 2}
LOSS_QUESTIONS = {
    "loss_if_1h_late": "Is anything lost if the result is 1 hour late?",
    "loss_if_15min_late": "Is anything lost if the result is 15 minutes late?",
    "loss_if_1min_late": "Is anything lost if the result is 1 minute late?",
}
MODE_QUESTIONS = {
    "runs_continuously": "Does the pipeline run continuously (always-on processing)?",
    "runs_every_15min_or_less": "If not continuous: does it run on a schedule every 15 minutes or more often?",
}
FIX_FIELDS = ("capability", "file", "done_when", "tradeoff")


def q(question: str) -> dict:
    return {"q": question, "answer": "", "evidence": ""}


# ---------------------------------------------------------------- template


def build_template() -> dict:
    rubric = kbdata.load_rubric()
    cases = kbdata.load_cases()
    patterns = kbdata.load_patterns()
    principles = kbdata.load_principles()
    checks = {}
    for dim in rubric["dimensions"].values():
        if "gate" in dim:
            checks[dim["gate"]["id"]] = q(dim["gate"]["q"])
        for level in dim["levels"]:
            for c in level:
                if "derived" not in c:
                    checks[c["id"]] = q(c["q"])
    seg = {k: q(v) for k, v in rubric["segment_questions"].items()}
    return {
        "_instructions": (
            "Answer every 'answer' with yes, no, or unknown (reads_committed_only also allows n/a). "
            "Every yes or no needs evidence: file:line, a config value, a metric name, or 'user: <quote>'. "
            "Do not change any 'q'. Copy the segment object once per data-flow segment."
        ),
        "pipeline": "",
        "cases": {
            cid: q(f"Does a step of this pipeline match: {c['scenario']}")
            for cid, c in cases.items()
        },
        "patterns": {
            k: q(f"Does this flow describe the pipeline: {p['flow']}")
            for k, p in patterns.items()
        },
        "segments": [{"name": "<upstream> -> <reader>", **seg}],
        "checks": checks,
        "principles": {pid: q(p["check"]) for pid, p in principles.items()},
        "mistakes": {
            f"{cid}-{i}": q(f"{cid} ({c['name']}) common mistake present: {m}")
            for cid, c in cases.items()
            for i, m in enumerate(c["mistakes"], 1)
        },
        "mode": {k: q(v) for k, v in {**LOSS_QUESTIONS, **MODE_QUESTIONS}.items()},
        "passthrough_component": q(
            "Is there a component that passes data through unchanged (no state, window, join, or cleaning)? "
            "Name it and cite file:line in evidence."
        ),
        "fixes": {},
    }


# ---------------------------------------------------------------- validation


def validate(a: dict) -> list[str]:
    errors: list[str] = []

    def need(
        path: str, item: object, allowed=ANSWERS, evidence_for=("yes", "no")
    ) -> None:
        ans = answer_of(item)
        if ans not in allowed:
            errors.append(
                f"{path}: answer must be one of {', '.join(allowed)} (got {ans!r})"
            )
        elif ans in evidence_for and not evidence_of(item):
            errors.append(f"{path}: answer {ans!r} needs evidence")

    for section in (
        "cases",
        "patterns",
        "checks",
        "principles",
        "mistakes",
        "mode",
        "segments",
    ):
        if section not in a:
            errors.append(f"missing section {section!r}; start again from 'template'")
    if errors:
        return errors
    for cid, item in a["cases"].items():
        need(f"cases.{cid}", item, evidence_for=("yes",))
    for k, item in a["patterns"].items():
        need(f"patterns.{k}", item, evidence_for=("yes",))
    if sum(answer_of(v) == "yes" for v in a["patterns"].values()) > 1:
        errors.append("patterns: answer yes for at most one pattern (the closest one)")
    for cid, item in a["checks"].items():
        need(f"checks.{cid}", item)
    for pid, item in a["principles"].items():
        need(f"principles.{pid}", item)
    matched = {c for c, v in a["cases"].items() if answer_of(v) == "yes"}
    for key, item in a["mistakes"].items():
        if key.split("-")[0] in matched:
            need(f"mistakes.{key}", item, evidence_for=("yes",))
    for key, item in a["mode"].items():
        need(f"mode.{key}", item)
    need("passthrough_component", a.get("passthrough_component", {}))
    if not a["segments"]:
        errors.append("segments: add one object per data-flow segment")
    for i, seg in enumerate(a["segments"]):
        name = seg.get("name", "")
        if not name or name.startswith("<"):
            errors.append(
                f"segments[{i}].name: write the segment as 'upstream -> reader'"
            )
        for key in (
            "input_replayable",
            "progress_durable",
            "output_atomic",
            "loses_records_on_failure",
        ):
            need(f"segments[{i}].{key}", seg.get(key, {}))
        need(
            f"segments[{i}].reads_committed_only",
            seg.get("reads_committed_only", {}),
            allowed=(*ANSWERS, "n/a"),
        )
    return errors


# ---------------------------------------------------------------- computation


def segment_guarantee(seg: dict) -> tuple[str, str]:
    a = {k: answer_of(seg.get(k, {})) for k in seg if k != "name"}
    if a["loses_records_on_failure"] == "yes":
        return "at-most-once", "a failure skips records or loses in-flight state"
    if a["input_replayable"] == "no":
        return "at-most-once", "input cannot be re-read"
    if a["progress_durable"] == "no":
        return "at-most-once", "read position not saved durably"
    unknown = [
        k
        for k in (
            "loses_records_on_failure",
            "input_replayable",
            "progress_durable",
            "output_atomic",
            "reads_committed_only",
        )
        if a[k] == "unknown"
    ]
    if unknown:
        return "UNKNOWN", "unknown: " + ", ".join(unknown)
    if a["output_atomic"] == "yes" and a["reads_committed_only"] in ("yes", "n/a"):
        return (
            "exactly-once",
            "replayable input, durable position, atomic output, committed reads",
        )
    if a["output_atomic"] == "no":
        return "at-least-once", "output is not transactional or idempotent"
    return "at-least-once", "reads uncommitted data"


def end_to_end(guarantees: list[str]) -> str:
    if not guarantees:
        return "UNKNOWN"
    for g in ("at-most-once", "UNKNOWN", "at-least-once"):
        if g in guarantees:
            return g
    return "exactly-once"


def derived(name: str, guarantees: list[str]) -> str:
    if name == "segments_all_exactly_once":
        if not guarantees:
            return "unknown"
        if any(g in ("at-most-once", "at-least-once") for g in guarantees):
            return "no"
        return "unknown" if "UNKNOWN" in guarantees else "yes"
    raise ValueError(f"unknown derived check {name}")


def score_dimension(
    dim: dict, a: dict, guarantees: list[str]
) -> tuple[object, list[str], str]:
    """Return (score or 'UNKNOWN'/'N/A', evidence lines, note)."""

    def answer(check: dict) -> tuple[str, str]:
        if "derived" in check:
            return derived(check["derived"], guarantees), "computed from segments"
        item = a["checks"].get(check["id"], {})
        return answer_of(item), evidence_of(item)

    if "gate" in dim:
        gate = dim["gate"]
        ans, ev = answer(gate)
        if ans == "no":
            return dim["gate"]["if_no"], [f"{gate['id']}: no — {ev}"], ""
        if ans == "unknown":
            return "UNKNOWN", [f"{gate['id']}: unknown"], ""
    score = 0
    for level_no, level in enumerate(dim["levels"], 1):
        results = [(c["id"], *answer(c)) for c in level]
        if all(r[1] == "yes" for r in results):
            score = level_no
            continue
        lines = [
            f"{cid}: {ans}" + (f" — {ev}" if ev else "")
            for cid, ans, ev in results
            if ans != "yes"
        ]
        if any(r[1] == "no" for r in results):
            return score, lines, ""
        if level_no == 1:
            return "UNKNOWN", lines, ""
        return score, lines, f"level {level_no} UNKNOWN"
    return score, ["all checks yes"], ""


def q1_bucket(mode: dict) -> str:
    order = (
        ("loss_if_1h_late", "1h+"),
        ("loss_if_15min_late", "15min"),
        ("loss_if_1min_late", "1min"),
    )
    for key, bucket in order:
        ans = answer_of(mode.get(key, {}))
        if ans == "no":
            return bucket
        if ans != "yes":
            return "UNKNOWN"
    return "1s"


def mode_for_q1(bucket: str) -> str:
    return {
        "1h+": "scheduled batch",
        "15min": "micro-batch",
        "1min": "continuous streaming",
        "1s": "continuous streaming",
    }.get(bucket, "UNKNOWN")


def current_mode(mode: dict) -> str:
    cont = answer_of(mode.get("runs_continuously", {}))
    if cont == "yes":
        return "continuous streaming"
    if cont != "no":
        return "UNKNOWN"
    micro = answer_of(mode.get("runs_every_15min_or_less", {}))
    return {"yes": "micro-batch", "no": "scheduled batch"}.get(micro, "UNKNOWN")


def pnum(pid: str) -> int:
    return int(pid[1:])


def failing_checks(dim: dict, a: dict, guarantees: list[str]) -> list[str]:
    """Checks answered no at level 1 of a dimension that scored 0."""
    out = []
    for c in dim["levels"][0]:
        if "derived" in c:
            ans = derived(c["derived"], guarantees)
        else:
            ans = answer_of(a["checks"].get(c["id"], {}))
        if ans == "no":
            out.append(c["id"])
    return out


def compute(a: dict) -> dict:
    rubric = kbdata.load_rubric()
    cases = kbdata.load_cases()
    dims = rubric["dimensions"]
    p_to_dim = {p: d for d, v in dims.items() for p in v["principles"]}
    tie = {d: i for i, d in enumerate(rubric["tie_order"])}

    segs = [(s["name"], *segment_guarantee(s)) for s in a["segments"]]
    guarantees = [g for _, g, _ in segs]

    scores, score_lines, notes = {}, {}, {}
    for d, dim in dims.items():
        scores[d], score_lines[d], notes[d] = score_dimension(dim, a, guarantees)

    matched = sorted(
        (c for c, v in a["cases"].items() if answer_of(v) == "yes"), key=pnum_case
    )
    current = next((k for k, v in a["patterns"].items() if answer_of(v) == "yes"), None)

    def severity(pid: str) -> str:
        d = p_to_dim.get(pid)
        if pid in rubric["severity"]["high_principles"] or (d and scores[d] == 0):
            return "High"
        if d is None or scores[d] == 1:
            return "Medium"
        return "Low"

    violated = [
        (pid, severity(pid), p_to_dim.get(pid), evidence_of(item))
        for pid, item in sorted(a["principles"].items(), key=lambda kv: pnum(kv[0]))
        if answer_of(item) == "no"
    ]

    items = [(pid, "principle", pid) for pid, *_ in violated]
    for key, item in a["mistakes"].items():
        cid = key.split("-")[0]
        if cid in matched and answer_of(item) == "yes":
            items.append((key, "mistake", cases[cid]["principles"][0]))
    # A dimension scored 0 always gets a fix: one per level-1 check answered no.
    check_dim = {}
    for d, dim in dims.items():
        covered = any(p_to_dim.get(pid) == d for _, _, pid in items)
        if scores[d] == 0 and not covered:
            for cid in failing_checks(dim, a, guarantees):
                items.append((cid, "check", None))
                check_dim[cid] = d

    fixes, skipped = [], []
    for key, kind, pid in items:
        d = check_dim[key] if kind == "check" else p_to_dim.get(pid)
        s = scores.get(d) if d else None
        if d is None:
            group, sub = 4, 0
        elif not isinstance(s, int) or s == 3:
            skipped.append((key, pid, f"{dims[d]['name']} is {s}"))
            continue
        elif s == 0:
            group, sub = 1, 0
        elif d in rubric["foundation"] and s == 1:
            group, sub = 2, 0
        else:
            group, sub = 3, s
        order = (
            group,
            sub,
            tie.get(d, 99),
            pnum(pid) if pid else 0,
            {"check": 0, "principle": 1, "mistake": 2}[kind],
            key,
        )
        fixes.append(
            {
                "key": key,
                "kind": kind,
                "principle": pid or "-",
                "dimension": dims[d]["name"] if d else "(not in map)",
                "group": group,
                "order": order,
            }
        )
    fixes.sort(key=lambda f: f["order"])

    # architecture note
    q1 = q1_bucket(a["mode"])
    cur_mode = current_mode(a["mode"])
    reasons = []
    if (
        q1 != "UNKNOWN"
        and cur_mode != "UNKNOWN"
        and MODE_RANK[mode_for_q1(q1)] < MODE_RANK[cur_mode]
    ):
        reasons.append(
            f"condition 1: Q1 = {q1} needs only {mode_for_q1(q1)}, but the pipeline runs {cur_mode}"
        )
    p2 = answer_of(a["principles"].get("P2", {}))
    pt = a.get("passthrough_component", {})
    if p2 == "no" and answer_of(pt) == "yes":
        reasons.append(
            f"condition 2: P2 violated; pass-through component: {evidence_of(pt)}"
        )
    allowed = sorted({p for c in matched for p in cases[c]["patterns"]})
    if allowed and (current is None or current not in allowed):
        reasons.append(
            f"condition 3: current pattern {current or 'none'} is not in the matched cases' lists {allowed}"
        )

    return {
        "segments": segs,
        "end_to_end": end_to_end(guarantees),
        "pattern": current,
        "matched": matched,
        "scores": scores,
        "score_lines": score_lines,
        "notes": notes,
        "violated": violated,
        "fixes": fixes,
        "skipped": skipped,
        "q1": q1,
        "current_mode": cur_mode,
        "arch_reasons": reasons,
    }


def pnum_case(cid: str) -> int:
    return int(cid[1:])


# ---------------------------------------------------------------- rendering


def cell(text: str) -> str:
    return re.sub(r"\s+", " ", str(text)).replace("|", "\\|")


def render(a: dict, r: dict) -> tuple[str, list[str], list[str]]:
    rubric = kbdata.load_rubric()
    dims = rubric["dimensions"]
    out = [
        "<!-- computed by streaming-etl-assess/scripts/assess.py; copy unchanged -->",
        "",
    ]
    out += [
        "### Delivery chain (report section 1)",
        "",
        "| Segment | Guarantee | Reason |",
        "|---|---|---|",
    ]
    out += [f"| {cell(n)} | {g} | {cell(why)} |" for n, g, why in r["segments"]]
    out += [
        "",
        f"End-to-end guarantee: **{r['end_to_end']}** (weakest segment, P6).",
        f"Current pattern: **{r['pattern'] or 'none matches'}**. Matched cases: {', '.join(r['matched']) or 'none'}.",
        f"Q1 (from the loss questions): **{r['q1']}**. Current mode: **{r['current_mode']}**.",
        "",
    ]

    out += [
        "### Maturity scores (report section 4)",
        "",
        "| Dimension | Score | Deciding checks |",
        "|---|---|---|",
    ]
    for d in rubric["tie_order"]:
        note = f" ({r['notes'][d]})" if r["notes"][d] else ""
        out.append(
            f"| {dims[d]['name']} | {r['scores'][d]}{note} | {cell('; '.join(r['score_lines'][d]))} |"
        )

    out += ["", "### Violated principles (report section 5)", ""]
    if r["violated"]:
        out += ["| Principle | Severity | Dimension | Evidence |", "|---|---|---|---|"]
        out += [
            f"| {p} | {sev} | {dims[d]['name'] if d else '(not in map)'} | {cell(ev)} |"
            for p, sev, d, ev in r["violated"]
        ]
    else:
        out.append("None.")

    missing = []
    out += ["", "### Fix list in priority order (report section 6)", ""]
    if r["fixes"]:
        out += [
            "| # | Fixes | Principle | Dimension | Capability to add | File | Done when | Trade-off row |",
            "|---|---|---|---|---|---|---|---|",
        ]
        for i, f in enumerate(r["fixes"], 1):
            text = a.get("fixes", {}).get(f["key"], {})
            vals = [cell(text.get(k, "")) for k in FIX_FIELDS]
            if not all(vals):
                missing.append(f["key"])
                vals = [v or "(missing)" for v in vals]
            label = f["key"] if f["kind"] == "principle" else f"{f['key']} ({f['kind']})"
            out.append(
                f"| {i} | {label} | {f['principle']} | {f['dimension']} | "
                + " | ".join(vals)
                + " |"
            )
    else:
        out.append("No fixes.")
    if r["scores"]["correctness"] in (0, 1) or r["scores"]["recoverability"] in (0, 1):
        out += [
            "",
            "Correctness or Recoverability is below 2: do not recommend new features or an engine change.",
        ]

    out += ["", "### Architecture note (report section 7)", ""]
    if r["arch_reasons"]:
        out.append("Architecture review recommended: run streaming-etl-design.")
        out += [f"- {cell(x)}" for x in r["arch_reasons"]]
    else:
        out.append("No architecture change needed.")

    src = kbdata.load_evidence_sources()
    todo = [cid for cid, item in a["checks"].items() if answer_of(item) == "unknown"]
    todo += [p for p, item in a["principles"].items() if answer_of(item) == "unknown"]
    rows = [(k, src[k]) for k in todo]
    for n, g, why in r["segments"]:
        if g == "UNKNOWN":
            keys = why.removeprefix("unknown: ").split(", ")
            rows += [(f"segment {n}: {k}", src[k]) for k in keys if k in src]
    compact = [f"- {cell(k)} -> {cell(v['where'])}; search: {cell(v['search'])}" for k, v in rows]
    out += ["", "### Open questions (report section 2)", ""]
    if rows:
        out += [
            "| Item | Where to look | Search for | If it stays unknown | Real-world experience |",
            "|---|---|---|---|---|",
        ]
        out += [
            f"| {cell(k)} | {cell(v['where'])} | {cell(v['search'])} | {cell(v['impact'])} | "
            + cell(
                v["experience"]
                + (f" [{', '.join(v['sources'])}]" if v["sources"] else "")
            )
            + " |"
            for k, v in rows
        ]
        needed = list(dict.fromkeys(v["where"] for _, v in rows))
        out += ["", "Material to request when no files are available:"]
        out += [f"- {cell(x)}" for x in needed]
        cited = sorted(
            {sid for _, v in rows for sid in v["sources"]}, key=lambda x: int(x[1:])
        )
        if cited:
            lst = kbdata.load_source_list()
            out += ["", "Sources cited above (public pages; type as stated by each):"]
            out += [
                f"- {sid}: [{cell(lst[sid]['title'])}]({lst[sid]['url']}) ({cell(lst[sid]['type'])})"
                for sid in cited
            ]
    else:
        out.append("None.")
    if r["skipped"]:
        out += ["", "No fix written:"]
        out += [f"- {cell(k)}: no fix, because {cell(why)}" for k, _p, why in r["skipped"]]
    return "\n".join(out) + "\n", missing, compact


BLOCKS = {
    "delivery_chain": "### Delivery chain",
    "open_questions": "### Open questions",
    "scores": "### Maturity scores",
    "violations": "### Violated principles",
    "fixes": "### Fix list",
    "architecture": "### Architecture note",
}


def split_blocks(text: str) -> dict[str, str]:
    """Cut the computed text into the named blocks (heading line included)."""
    parts = re.split(r"(?m)^(?=### )", text)
    found = {}
    for key, head in BLOCKS.items():
        found[key] = next((x.strip() for x in parts if x.startswith(head)), "")
    return found


def short_view(blocks: dict[str, str], compact: list[str], full: Path) -> str:
    """What the model reads: small blocks in full, big blocks by reference."""
    shown = [blocks[k] for k in ("delivery_chain", "scores", "violations", "architecture")]
    items = "\n".join(compact)
    shown.append(f"### Open items ({len(compact)})\n{items}")
    shown.append(f"Full computed text: {full}")
    return "\n\n".join(shown) + "\n"


def assemble(head: Path, computed: Path, out: Path) -> list[str]:
    """Replace {{name}} markers in the hand-written head with computed blocks."""
    blocks = split_blocks(computed.read_text(encoding="utf-8"))
    body = head.read_text(encoding="utf-8")
    bad = [m for m in re.findall(r"\{\{(\w+)\}\}", body) if m not in blocks]
    if bad:
        return [f"unknown marker {{{{{m}}}}}" for m in bad]
    empty = [k for k, v in blocks.items() if not v]
    if empty:
        return [f"computed file has no block for {{{{{k}}}}}" for k in empty]
    lacking = [k for k in blocks if "{{" + k + "}}" not in body]
    if lacking:
        return [f"marker missing: {{{{{k}}}}}" for k in lacking]
    for k, v in blocks.items():
        body = body.replace("{{" + k + "}}", v)
    out.write_text(body, encoding="utf-8")
    return []


# ---------------------------------------------------------------- main


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    t = sub.add_parser("template", help="write a new answers file")
    t.add_argument(
        "--out", type=Path, help="default: a new file in the system temp folder"
    )
    s = sub.add_parser("score", help="compute the report sections from an answers file")
    s.add_argument("answers", type=Path)
    s.add_argument("--full", type=Path, help="also write the full computed text here")
    m = sub.add_parser("assemble", help="merge computed blocks into the hand-written report")
    m.add_argument("head", type=Path, help="report with {{block}} markers")
    m.add_argument("computed", type=Path, help="file written by score --full")
    m.add_argument("out", type=Path)
    args = p.parse_args(argv)

    if args.cmd == "template":
        out = args.out or Path(tempfile.gettempdir()) / "streaming-etl-assess" / (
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
    text, missing, compact = render(answers, compute(answers))
    full = args.full or args.answers.with_suffix(".computed.md")
    try:
        full.write_text(text, encoding="utf-8")
    except OSError as exc:
        print(f"cannot write {full}: {exc}", file=sys.stderr)
        return 5
    print(short_view(split_blocks(text), compact, full), end="")
    if missing:
        print(
            f'\nFix text missing for: {", ".join(missing)}. Add them under "fixes" with keys '
            f"{', '.join(FIX_FIELDS)}, then rerun.",
            file=sys.stderr,
        )
        return 3
    return 0


if __name__ == "__main__":
    sys.exit(main())
