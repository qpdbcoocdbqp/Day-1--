"""Read the streaming-etl knowledge base (markdown and JSON) into Python structures.

Shared by streaming-etl-assess/scripts/assess.py and streaming-etl-design/scripts/design.py.
Standard library only. Every parser fails loudly (KbError) when the markdown layout changes,
so a broken kb never produces silent wrong answers.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

KB = Path(__file__).resolve().parent.parent

ANSWERS = ("yes", "no", "unknown")
SENSITIVITY_RANK = (("very high", 4), ("high", 3), ("medium", 2), ("low", 1))


class KbError(Exception):
    pass


def _read(name: str) -> str:
    return (KB / name).read_text(encoding="utf-8")


def _table_rows(text: str, header_start: str) -> list[list[str]]:
    """Rows of the first markdown table whose header line starts with header_start."""
    lines = text.splitlines()
    for i, line in enumerate(lines):
        if line.startswith(header_start):
            rows = []
            for row in lines[i + 2 :]:
                if not row.startswith("|"):
                    break
                rows.append([c.strip() for c in row.strip().strip("|").split("|")])
            if not rows:
                raise KbError(f"table '{header_start}' has no rows")
            return rows
    raise KbError(f"table '{header_start}' not found")


def load_rubric() -> dict:
    return json.loads(_read("rubric.json"))


def load_source_list() -> dict[str, dict]:
    """Source id -> title, url, type (the public pages cited by evidence-sources.json)."""
    return json.loads(_read("evidence-sources.json"))["sources"]


def load_evidence_sources() -> dict[str, dict]:
    """Item id (check, principle or segment question) -> where, search, impact."""
    data = json.loads(_read("evidence-sources.json"))
    items = data["items"]
    for key, item in items.items():
        if not all(item.get(f) for f in ("where", "search", "impact", "experience")):
            raise KbError(
                f"evidence-sources.json: {key} needs where, search, impact, experience"
            )
        for sid in item.get("sources", []):
            if sid not in data["sources"]:
                raise KbError(f"evidence-sources.json: {key} cites unknown source {sid}")
    return items


def sensitivity_rank(text: str) -> int:
    for word, rank in SENSITIVITY_RANK:
        if text.startswith(word):
            return rank
    return 0


def load_cases() -> dict[str, dict]:
    """C-ID -> name, sensitivity, patterns (list of letters, or [] when it inherits), principles, mistakes."""
    text = _read("cases.md")
    cases: dict[str, dict] = {}
    for row in _table_rows(text, "| # | Case |"):
        cid, name, _state, sens, patterns = row[0], row[1], row[2], row[3], row[4]
        letters = (
            re.findall(r"\b([A-F])\b", patterns)
            if not patterns.startswith("inherits")
            else []
        )
        cases[cid] = {
            "name": name,
            "sensitivity": sens,
            "rank": sensitivity_rank(sens),
            "patterns": letters,
            "principles": [],
            "mistakes": [],
            "scenario": "",
        }
    for m in re.finditer(r"^## (C\d+)\. .*?(?=^## |\Z)", text, flags=re.M | re.S):
        cid, body = m.group(1), m.group(0)
        if cid not in cases:
            raise KbError(f"{cid} has a section but no quick-table row")
        p = re.search(r"^- \*\*Principles\*\*: (.+)$", body, flags=re.M)
        k = re.search(r"^- \*\*Common mistakes\*\*: (.+)$", body, flags=re.M)
        sc = re.search(r"^- \*\*Scenario\*\*: (.+)$", body, flags=re.M)
        if not p or not k or not sc:
            raise KbError(
                f"{cid}: Scenario, Principles or Common mistakes line missing"
            )
        cases[cid]["scenario"] = sc.group(1)
        cases[cid]["principles"] = re.findall(r"P\d+", p.group(1))
        cases[cid]["mistakes"] = [
            s.strip().rstrip(".") for s in k.group(1).split(";") if s.strip()
        ]
    missing = [c for c, v in cases.items() if not v["principles"]]
    if missing:
        raise KbError(f"no section found for {missing}")
    return cases


def load_principles() -> dict[str, dict]:
    """P-ID -> title, check."""
    text = _read("principles.md")
    out: dict[str, dict] = {}
    for m in re.finditer(
        r"^\*\*(P\d+)\. (.+?)\*\*\n(?:- Rule: .*\n)?- Check: (.+)$", text, flags=re.M
    ):
        out[m.group(1)] = {"title": m.group(2), "check": m.group(3)}
    if len(out) != 24:
        raise KbError(f"expected 24 principles in principles.md, parsed {len(out)}")
    return out


def load_patterns() -> dict[str, dict]:
    """Letter -> name and baseline profile (latency, run cost, ...)."""
    text = _read("design-rules.md")
    out: dict[str, dict] = {}
    for row in _table_rows(text, "| Pattern | Flow |"):
        letter, name = row[0].split(". ", 1)
        out[letter] = {"name": name, "flow": row[1]}
    for row in _table_rows(text, "| Pattern | Latency |"):
        if row[0] not in out:
            raise KbError(f"baseline row for unknown pattern {row[0]}")
        out[row[0]]["profile"] = {
            "Latency": row[1],
            "Run cost": row[2],
            "Correctness effort": row[3],
            "Operations burden": row[4],
            "Flexibility": row[5],
        }
    if sorted(out) != list("ABCDEF") or any("profile" not in v for v in out.values()):
        raise KbError("design-rules.md §5/§7 must define A-F with a baseline profile row each")
    return out


def answer_of(item: object) -> str:
    """Normalise an answer object {'answer': ..., 'evidence': ...} or a bare string."""
    value = item.get("answer", "") if isinstance(item, dict) else item
    return str(value or "").strip().lower()


def evidence_of(item: object) -> str:
    return str(item.get("evidence", "") or "").strip() if isinstance(item, dict) else ""
