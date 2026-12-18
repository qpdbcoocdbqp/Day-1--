# Streaming ETL skills

Three Claude Code skills and one shared knowledge folder. The skills use English, fixed steps and output templates. The LLM only answers yes/no questions with evidence; scripts compute every score and decision (`streaming-etl-assess/scripts/assess.py`, `streaming-etl-design/scripts/design.py`).

| Folder | Kind | Job | Writes to |
|---|---|---|---|
| `streaming-etl-assess/` | skill | Audit an existing pipeline, or answer one question about it. Read-only. | nothing (report in chat) |
| `streaming-etl-design/` | skill | Design a new pipeline or choose technology, compared with every architecture pattern. | nothing (report in chat) |
| `streaming-etl-update/` | skill | Monthly refresh: fetch sources, classify new items, update the landscape. | `streaming-etl-kb/landscape/`, `streaming-etl-kb/updates/` |
| `streaming-etl-kb/` | data, no SKILL.md | Principles, questions, rubric, patterns, cases (tool-agnostic) and landscape (dated). | edited by humans; see its README |
| `tests/` | tests, not installed | Unit tests of the two scripts, eval prompts with answer keys (`tests/evals/`), and a grader. No skill reads this folder. | — |

Boundaries:
- assess never proposes a new design; if the design itself is wrong it says "run streaming-etl-design".
- design never audits code; it starts from requirements (questions Q1–Q10).
- update never edits principles or cases; it writes a PROPOSAL entry in `streaming-etl-kb/landscape/evidence.md` for a human to decide.

## Install

The skills read the kb through `../streaming-etl-kb/`, so all four folders must sit side by side under `~/.claude/skills/`. On Windows, create junctions (run in `cmd` from this folder):

```
mklink /J "%USERPROFILE%\.claude\skills\streaming-etl-assess" "%CD%\streaming-etl-assess"
mklink /J "%USERPROFILE%\.claude\skills\streaming-etl-design" "%CD%\streaming-etl-design"
mklink /J "%USERPROFILE%\.claude\skills\streaming-etl-update" "%CD%\streaming-etl-update"
mklink /J "%USERPROFILE%\.claude\skills\streaming-etl-kb" "%CD%\streaming-etl-kb"
```

On macOS or Linux use `ln -s "$PWD/<folder>" ~/.claude/skills/<folder>` for the same four folders.

To uninstall, remove only the links (`rmdir` on a junction removes the link, not the target).

## Tests

Tests live only in `tests/`, outside the four installed folders, so no skill can read an answer key.

- Computation (no LLM): `python -I -m unittest discover -s tests` from this folder. Run after any change to a script, rubric.json, cases.md, principles.md or design-rules.md.
- LLM runs: prompts and answer keys in `tests/evals/assess-kafka-flink.md` and `tests/evals/design-scenarios.md`; grade an answers file with `python -I tests/grade_eval.py <key> <answers file>`. Any model may run them.
- update: `streaming-etl-update/fetcher/README.md` (fetcher check) and `python -I streaming-etl-update/scripts/fetch_updates.py --dry-run --only <source>`.
