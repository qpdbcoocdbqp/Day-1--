# streaming-etl-kb

Shared knowledge for the streaming-etl skills. **This folder is not a skill.** It has no SKILL.md and is never invoked on its own.

## Who reads and writes what

| File | Content | Read by | Written by |
|---|---|---|---|
| [principles.md](principles.md) | P1–P24: rule + yes/no check | assess, design | humans only |
| [questions.md](questions.md) | Q1–Q10 fact-finding questions | assess, design | humans only |
| [rubric.json](rubric.json) | Rubric checks (yes/no), principle map, tie order: the data assess.py scores with. The scoring rules are in the docstring of `streaming-etl-assess/scripts/assess.py` | assess.py | humans only |
| [evidence-sources.json](evidence-sources.json) | For every check, principle and segment question that can be `unknown`: where to look, what to search for, what it means if unknown. Generic words only. Each item also carries `experience` and `sources` (public web pages read 2026-12-19); an empty `sources` list means author judgment | assess.py | humans only |
| [lib/kbdata.py](lib/kbdata.py) | Parses cases.md, principles.md, design-rules.md, rubric.json for both scripts | assess.py, design.py | humans only |
| [design-rules.md](design-rules.md) | §1–§4 layer rules, §5 patterns A–F, §6 pattern choice, §7 baseline profile, §8 backfill, §9 delivery plan (computed by design.py) | design, assess (§5), design.py | humans only |
| [reference.md](reference.md) | §1 13-capability tool checklist + tool selection procedure, §2 trade-off rows, §3 SLIs, SLO template, alert rules | assess, design | humans only |
| [cases.md](cases.md) | Cases C1–C15 | assess, design | humans only |
| [landscape/tools-YYYY-MM.md](landscape/tools-2026-12.md) | Versions and capability → tool tables (dated, goes stale) | design, assess (fixes only) | update |
| [landscape/evidence.md](landscape/evidence.md) | Append-only evidence log | humans (to decide changes) | update |
| [landscape/sources.json](landscape/sources.json) | Tracked sources, with status, notes, selection rules, manual and excluded sources | update | update (registry fixes), humans (add/remove sources) |
| [updates/](updates/) | Monthly digests (update records) | update | update |

## Source rule

The example projects elsewhere in this repo (kafka-flink, k2i, examples/) are toy cases, not correct answers. Never base a principle, case, rubric check, landscape fact or skill instruction on them.

## Layer rule

A rule that stops being true when you swap the tool belongs in `landscape/`, not in the tool-agnostic files.

## Change thresholds

| Layer | Files | Threshold |
|---|---|---|
| Principles | principles.md, rubric.json, design-rules.md, reference.md, questions.md | At least two independent sources, at least one not a vendor, showing a rule no longer holds. A human edits, and changes the scripts if a computed rule changed. |
| Cases | cases.md | The three rules at the end of cases.md. A human edits. Keep the quick-table, Scenario, Common mistakes, and Principles line formats: the scripts parse them. |
| Landscape | landscape/ | One primary source, with date and stance. The update skill may edit. |

