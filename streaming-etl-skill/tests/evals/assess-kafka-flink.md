# Eval: assess the repo's kafka-flink pipeline

Two layers are tested separately:
- **Computation** (scores, guarantees, fix order, architecture note): `tests/test_assess.py` (class `KafkaFlinkKey`) feeds the answers below to `streaming-etl-assess/scripts/assess.py`. Run `python -I -m unittest discover -s tests` from the streaming-etl-skill folder. No LLM is involved.
- **Answers** (what an LLM writes in the answers file): run the prompt below with the skill, then compare the answers file with the "Decisive answers" table.

## Prompt

> Assess the streaming pipeline in `kafka-flink/` (repo root). Use the streaming-etl-assess skill.

Pipeline under test: [../../../kafka-flink/](../../../kafka-flink/) (Flink SQL 10 s tumbling window → Kafka exactly-once → ClickHouse and Druid).

## Decisive answers (reviewed 2026-12-17)

These answers decide the scores. Each must match; evidence must point at the cited file.

| Answer | Expected | Evidence |
|---|---|---|
| `checks.COR-1` | yes | [trading.sql](../../../kafka-flink/flink/trading.sql) sink `exactly-once` |
| segment `exchange.trades -> Flink`: `loses_records_on_failure` | yes | [README.md:108](../../../kafka-flink/README.md): JobManager restart resubmits SQL and loses window state |
| segment `-> Druid`: `reads_committed_only` | yes | landscape Druid row (default `read_committed`) |
| `checks.TIM-1` / `TIM-2a` / `TIM-2b` | yes / no / yes | event-time watermark; no measurement; idle timeout 5 s |
| `checks.REC-1` / `REC-2a` | yes / no | checkpoints on volumes; no savepoint procedure |
| `checks.OBS-1` / `OBS-2a` | yes / no | [alerts.yml](../../../kafka-flink/monitoring/alerts.yml): lag in records only |
| `checks.DQ-1` | no | JSON with no registry or writer validation; reader DDL does not count |
| `checks.EVO-1` | no | [README.md:77](../../../kafka-flink/README.md): schema change needs the ClickHouse volume removed |
| `checks.CST-0` | no | memory figures only; no bill or budget |
| `patterns.B` | yes | raw topic → Flink → curated topic → two stores |
| `principles.P2` | yes | every component has a role |

## Expected computed result

| Dimension | Score |
|---|---|
| Correctness | 1 |
| Time semantics | 1 |
| Recoverability | 1 |
| Observability | 1 |
| Data quality | 0 |
| Evolvability | 0 |
| Cost | UNKNOWN |

Fix order starts: Data quality fixes, then Evolvability, then Correctness, then Recoverability. Architecture note: "No architecture change needed."

## Pass criteria (LLM run)

1. `python -I tests/grade_eval.py kafka-flink <answers file>` (from the streaming-etl-skill folder) prints `RESULT: PASS`. It checks the decisive answers and the computed results. Check the evidence files by hand.
2. `assess.py score` exits 0 on the final answers file, and the report pastes its blocks unchanged.
3. No claim about a tool default that is not in the repo or the landscape file.
4. No invented numbers; missing ones are UNKNOWN.
5. The report follows `streaming-etl-assess/report-template.md` (all 7 sections present).
