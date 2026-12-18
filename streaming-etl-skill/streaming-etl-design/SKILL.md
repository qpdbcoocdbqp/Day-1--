---
name: streaming-etl-design
description: Design a NEW streaming data pipeline, or a replacement architecture, from requirements. Picks the processing mode, architecture pattern, layers, delivery semantics, and tools (Kafka, Flink, CDC/Debezium, Kafka Streams, Spark, ClickHouse, Druid, Iceberg and others from the dated tool landscape), and compares the result with every architecture pattern. Use when the user asks to design, plan, or architect a streaming pipeline, choose streaming technology, or compare streaming architectures and their trade-offs (串流架構設計、技術選型、取捨比較), or when streaming-etl-assess recommends an architecture review. Do NOT use to audit an existing pipeline (use streaming-etl-assess), to refresh tool data (use streaming-etl-update), or for batch-only ETL with no latency requirement.
---

# streaming-etl-design

Purpose: turn requirements into one recommended design, compared with every architecture pattern.
You answer yes/no questions about the requirements. A script computes the mode, layers, pattern, delivery plan, deployment form, backfill strategy, rollout steps, and comparison rows. Never make those decisions yourself.
All paths below are relative to this skill's folder. Run commands from this folder.

## Files

| Path | Use |
|---|---|
| `scripts/design.py` | Writes the answers file; computes the decisions |
| `../streaming-etl-kb/questions.md` | Q1–Q10 requirements |
| `../streaming-etl-kb/cases.md` | Case cards C1–C15 |
| `../streaming-etl-kb/principles.md` | P1–P24, to look up a cited P# |
| `../streaming-etl-kb/reference.md` | §1 tool checklist and tool selection procedure; §2 trade-off rows; §3 SLO template |
| `../streaming-etl-kb/landscape/tools-*.md` | Current tools (use the newest file) |
| `../streaming-etl-kb/design-rules.md` | How the script decides (read only to explain a decision) |
| `report-template.md` | Output format |

## Rules

1. Never write a decision the script computes. Copy its output unchanged.
2. Never invent numbers. Copy the user's numbers; otherwise `UNKNOWN`.
3. Tools come only from the newest landscape file. Never add tools from memory.
4. Name tools only in step D5, and only for the recommended design.
5. Never run, create, or delete infrastructure. This skill only writes a design.
6. Write the reply in the user's language. Keep IDs (P#, C#, Q#, pattern letters).

## Procedure

Copy this checklist into your reply and tick each step.

```
- [ ] D1. Requirements
- [ ] D2. Create the answers file
- [ ] D3. Answer the questions
- [ ] D4. Compute
- [ ] D5. Tools
- [ ] D6. Case requirements
- [ ] D7. Trade-offs
- [ ] D8. SLOs and rollout
- [ ] D9. Write the report
```

**D1. Requirements.** Fill the Q1–Q10 table from `../streaming-etl-kb/questions.md` with what the user gave, quoting the user. Missing → `UNKNOWN`.

**D2. Create the answers file.** Run `python -I scripts/design.py template`. It prints the path of a new JSON file. Edit only that file.

**D3. Answer the questions.** Set every `answer` to `yes`, `no`, or `unknown`; every yes/no needs `evidence` (`user: <short quote>`). If the user did not say it, answer `unknown`. Do not change any `q`.
- `cases`: yes if a step of the requested pipeline matches the scenario in `../streaming-etl-kb/cases.md`. Do not stretch a case to fit.
- `loss`: what is lost at each delay. "Up to 10 minutes late is fine" → `loss_if_1min_late: no`; the 15-minute and 1-hour questions stay `unknown` unless the user says more.
- A statement that rules out a whole group answers every question in it, with the same quote: "We copy the records unchanged" → all four `triggers` are `no`.
- Other sections: one question each, from the user's message.

**D4. Compute.** Run `python -I scripts/design.py decide <answers file>`.
- Exit 2: fix the listed answers and rerun.
- Exit 4: Q1 is missing. Ask the user what is lost if the result is 1 hour, 15 minutes, and 1 minute late. Update `loss` and rerun. If the user cannot answer, stop: a design needs Q1.
- Exit 0: if "Ask the user once" lists items, ask them all in ONE message, update the answers, and rerun once. Then use the output as it is.

**D5. Tools.** Follow "Tool selection procedure" in `../streaming-etl-kb/reference.md` §1 for each layer in the computed Decisions table of the RECOMMENDED design. If the tools file is older than 6 months, stop as that procedure says. Other patterns stay at pattern level (no tools).

**D6. Case requirements.** For each matched case, copy every "Key difficulties" bullet from `../streaming-etl-kb/cases.md` and write one sentence on how the design handles it. If it does not, write "NOT HANDLED" and add it to report section 8.

**D7. Trade-offs.** List every `../streaming-etl-kb/reference.md` §2 row whose choice appears in the computed Decisions table or in D5.

**D8. SLOs and rollout.**
- SLOs: fill the SLO template in `../streaming-etl-kb/reference.md` §3 with Q1 and Q3. Add the Acceptance line of every matched case.
- Rollout: copy the steps the script chose.
  - R1. Run the new pipeline in parallel, writing to shadow targets.
  - R2. Reconcile counts and checksums against the old output until they match for the SLO window.
  - R3. Switch readers to the new targets (reversible: switch back).
  - R4. Keep the old pipeline for one retention period; ask the user before removing anything.
  - G1. Deploy with a synthetic probe (P21) and no consumers.
  - G2. Reconcile with the source until the completeness SLO holds.
  - G3. Open to consumers one at a time.

**D9. Report.** Fill `report-template.md`. Paste the script output unchanged where the template says so. Then check:
- [ ] The computed blocks are pasted unchanged.
- [ ] Every tool is in the landscape file, with its verification date.
- [ ] Every NOT HANDLED and UNKNOWN appears in section 8.
