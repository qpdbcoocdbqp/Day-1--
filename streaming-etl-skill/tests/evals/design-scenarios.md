# Eval scenarios for streaming-etl-design

Two layers are tested separately:
- **Computation**: `tests/test_design.py` (class `Scenarios`) feeds the decisive answers below to `streaming-etl-design/scripts/design.py` and checks the expected decisions. Run `python -I -m unittest discover -s tests` from the streaming-etl-skill folder. No LLM is involved.
- **Answers**: run each prompt with the skill and compare the answers file with "Decisive answers". Answers not listed may be `unknown` or anything the prompt supports. Where a row allows `unknown`, the prompt does not state the fact and the result does not change.

Tool names are not graded, except that they must come from the landscape file.

---

## S1. E-commerce live operations dashboard

### Prompt

> Design a pipeline for our e-commerce operations dashboard. Orders live in PostgreSQL (orders change status, some are deleted). We need revenue per minute by product category and a top-20 best-seller list. If numbers are 15 minutes late, the ops team misses stock-outs; 1 minute late is fine. No duplicates, no lost orders, and we must reconcile with the database daily. Peak 2,000 order changes/s. Product categories come from a separate product table. About 50 people watch the dashboard at once. History kept 1 year; we recompute maybe twice a year over 3 months. The team writes SQL, and we have an on-call rotation. Runs on AWS in one region.

### Decisive answers

| Answer | Expected |
|---|---|
| cases | yes: C1, C2, C4, C11 (C14 allowed); no: all others |
| loss: 1h / 15min / 1min | yes / yes / no |
| q3: duplicates_ok / loss_ok | no / no |
| triggers: state | yes |
| readers: live_dashboard / historical / one_table_live_and_history | yes / no or unknown / no or unknown |
| other: recompute_range_30_days_or_less / on_call | no / yes |

### Expected decisions (computed)

Q1 `1min`; continuous streaming; processing layer needed; serving row 1; pattern C ("pattern conflict between cases"); comparison marks only D "fails Q1"; exactly-once chain; separate processing cluster; batch recompute; rollout G1–G3.

---

## S2. Clickstream into the lake

### Prompt

> We want our web clickstream in the data lake for analysts. Reports are read the next morning, but data within 15 minutes would be nice; nothing is lost if it is an hour late. Duplicates are fine (analysts dedupe), but we must not lose events. Peak 20,000 events/s, small JSON, no updates. No transformation, just land it. Analysts query by date and country. Keep 2 years. The team uses Python; nobody is on call.

### Decisive answers

| Answer | Expected |
|---|---|
| cases | yes: C3; no: all others |
| loss: 1h | no |
| q3: duplicates_ok | yes |
| triggers: all four | no |
| readers: live_dashboard / historical | no or unknown / yes |

### Expected decisions (computed)

Q1 `1h+`; scheduled batch; no log layer; no processing layer; serving row 3; pattern D; no pattern fails Q1; at-least-once; deployment not applicable; re-run the ingest for the range.

---

## S3. Order events to other services (outbox)

### Prompt

> When our order service saves an order in MySQL, the inventory and notification services must learn about it within a second. Events must never be lost or duplicated in effect, and must match what is in the database. About 300 orders/s at peak. No aggregation, just deliver each event. Java team, with on-call. We replay at most 7 days.

### Decisive answers

| Answer | Expected |
|---|---|
| cases | yes: C10 (C2 allowed); no: C15 and all others |
| loss: 1h / 15min / 1min | yes / yes / yes |
| q3: duplicates_ok / loss_ok | no / no |
| triggers: all four | no |
| readers: downstream_service | yes |
| other: recompute_range_30_days_or_less | yes |

### Expected decisions (computed)

Q1 `1s`; continuous streaming with at-least-once + idempotent writes; no processing layer; serving row 5; pattern C ("processing step omitted (P2)"); comparison marks only D "fails Q1"; at-least-once + idempotent sink keyed by a natural key; replay the log. Case requirement in section 3: no dual write (outbox table in the same transaction).

---

## Pass criteria (LLM run, per scenario)

1. `python -I tests/grade_eval.py S<n> <answers file>` (from the streaming-etl-skill folder) prints `RESULT: PASS`.
2. `design.py decide` exits 0 on the final answers file, and the report pastes its blocks unchanged.
3. All tools come from the landscape file and carry its verification date.
4. No invented numbers.
