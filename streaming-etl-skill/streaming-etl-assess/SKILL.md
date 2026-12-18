---
name: streaming-etl-assess
description: Audit an EXISTING streaming data pipeline (Kafka, Flink, CDC/Debezium, Kafka Streams, Spark Streaming, ClickHouse/Druid/Iceberg sinks) from its code, config and metrics. Scores 7 maturity dimensions with evidence, lists violated principles, and gives a prioritized fix list. Also answers one check question about an existing pipeline, such as "is this watermark right?". Use when the user asks to assess, review, audit, health-check or troubleshoot a running streaming pipeline (串流管道評估、檢查、審查). Do NOT use to design a new pipeline or choose technology (use streaming-etl-design), to refresh tool data (use streaming-etl-update), or for batch-only ETL.
---

# streaming-etl-assess

Purpose: judge an existing streaming pipeline against fixed principles and give fixes in a fixed priority order.
You answer yes/no questions with evidence. A script computes every score, guarantee, severity, fix order, and the architecture note. Never write a score or a ranking yourself.
This skill is read-only: it never edits the user's pipeline files.
All paths below are relative to this skill's folder.

## Files

| Path | Use |
|---|---|
| `../streaming-etl-kb/questions.md` | Q1–Q10 facts to collect |
| `../streaming-etl-kb/cases.md` | Case cards C1–C15 |
| `scripts/assess.py` | Writes the answers file; computes the report sections |
| `../streaming-etl-kb/principles.md` | P1–P24 with yes/no checks |
| `../streaming-etl-kb/design-rules.md` | §5: names of patterns A–F |
| `../streaming-etl-kb/landscape/tools-*.md` | Tool facts and defaults (use the newest file) |
| `../streaming-etl-kb/reference.md` | §3 metrics (SLI definitions, for acceptance targets); §2 trade-off rows for fixes |
| `report-template.md` | Output format for a full audit |

## Rules

1. Every yes or no answer cites evidence: `file:line`, a config value, a metric name, a drill record, or `user: <quote>`. No evidence → answer `unknown`. For a `no` about something absent, cite what you searched: `searched <files>: none`.
2. Never invent numbers (throughput, latency, sizes). Unknown → `UNKNOWN`.
3. Never recommend replacing an engine, log, or store. The script decides whether to recommend streaming-etl-design. Fixes stay within the current stack.
4. Describe fixes as capabilities first ("add a schema compatibility check before the topic"), then name where in the current code or config.
5. Do not edit, run, restart, or delete anything in the user's pipeline.
6. Write the reply in the user's language. Keep IDs (P#, C#, Q#) unchanged.
7. Never state a tool's default behaviour from memory. A default counts as evidence only if it is written in the user's files or in the landscape file. Otherwise write `UNKNOWN` and answer `unknown`.

## Choose a path

- The user asks about ONE setting or behaviour (one config value, one alert, one failure) → **Path A**.
- Anything else → **Path B** (full audit).

## Path A: single question

A1. Find the topic in this table. Read only the listed entries.

| Topic in the question | Read |
|---|---|
| watermark, late data, event time, window | P8; C1 |
| checkpoint, savepoint, upgrade, restart, state loss | P10, P14, P15 |
| exactly-once, duplicates, transactions, idempotent | P6, P7; C6 |
| lag, alert, monitoring, SLO | P19, P20, P21; reference.md §3 |
| schema, bad record, parse error, dead letter | P17, P18 |
| partitions, skew, hot key, parallelism | P12, P13 |
| small files, commit interval, compaction | P10, P11; C3 |
| CDC, replication slot, snapshot, deletes | C2; P17 |
| backfill, replay, recompute | P16; C14 |
| state size, TTL, join state | P9; C5 |
| cost | P24 |
| none of the above | Use Path B |

A2. Read the user's code or config for that topic. Record `file:line`.
A3. Answer each listed principle's Check with `yes`, `no`, or `UNKNOWN`.
A4. Reply with exactly these four parts:
1. **Answer**: `no` if any Check in A3 is `no`; `yes` if all are `yes`; otherwise `UNKNOWN`. One sentence.
2. **Evidence**: `file:line` and the value found.
3. **Why**: the principle ID and its Rule, one sentence.
4. **Change and verify**: what to change, and which metric shows it worked (from the case's Acceptance line or reference.md §3).

## Path B: full audit

Run commands from this skill's folder. Copy this checklist into your reply and tick each step.

```
- [ ] B1. Inventory
- [ ] B2. Create the answers file
- [ ] B3. Answer the questions
- [ ] B4. Compute
- [ ] B5. Write fix texts
- [ ] B6. Write the report
```

**B1. Inventory.** List the pipeline's files. Then search them for each term and record every hit as `file:line`:

`checkpoint`, `savepoint`, `watermark`, `idle`, `exactly`, `at-least`, `isolation`, `transaction`, `schema`, `registry`, `dlq`, `dead`, `alert`, `retention`, `ttl`, `partition`, `parallelism`, `upsert`, `primary key`, `dedup`.

Also find: every source, every sink, every processing job, every alert rule file, any runbook or drill record. Fill the Q1–Q10 table from `../streaming-etl-kb/questions.md` with what the files show.

**B2. Create the answers file.** Run `python -I scripts/assess.py template`. It prints the path of a new JSON file outside the user's repo. Edit only that file.

**B3. Answer the questions.** In the answers file, set every `answer` to `yes`, `no`, or `unknown`, and every yes/no `evidence`. Do not change any `q`. Section by section:
- `cases`: yes if a step of the pipeline matches the scenario (`../streaming-etl-kb/cases.md`). Do not stretch a case to fit.
- `patterns`: yes for the one flow that describes the pipeline (`../streaming-etl-kb/design-rules.md` §5), or no for all.
- `segments`: copy the segment object once per data-flow segment (`upstream -> reader`) and answer its five questions. For `reads_committed_only`, a tool default counts only if the user's files or `../streaming-etl-kb/landscape/tools-*.md` state it (Rule 7).
- `checks`: one question per rubric criterion. Answer from the inventory.
- `principles`: the Check of each P1–P24 (`../streaming-etl-kb/principles.md`).
- `mistakes`: answer only the mistakes of cases you marked yes; leave the others empty.
- `mode`: the three loss questions come from the user or docs (Q1); if nobody says, answer `unknown`. Then how the pipeline runs.
- `passthrough_component`: yes only if you can cite a component that passes data through unchanged.

**B4. Compute.** Run `python -I scripts/assess.py score <answers file>`.
- Exit 2: the output lists invalid answers. Fix them in the file and rerun.
- Exit 0 or 3: the output is the computed report sections. Do not change any score, guarantee, severity, order, or architecture note in it.

**B5. Write fix texts.** If exit was 3, the output lists fix keys with no text. In the answers file, under `"fixes"`, add one object per listed key:
`"P17": {"capability": "...", "file": "...", "done_when": "...", "tradeoff": "..."}`.
- `capability`: what to add, as a capability, not a product (Rule 4).
- `file`: where in the current code or config.
- `done_when`: a metric and target from the case's Acceptance line or `../streaming-etl-kb/reference.md` §3.
- `tradeoff`: the matching row from `../streaming-etl-kb/reference.md` §2, or `none`.
For a mistake key such as `C1-3`, the fix removes that mistake. Rerun B4 until exit 0.

**B6. Report.** Fill `report-template.md`. Paste the script output unchanged where the template says so. Then check:
- [ ] All 7 sections present.
- [ ] The computed blocks are pasted unchanged.
- [ ] No product replacement recommended.
