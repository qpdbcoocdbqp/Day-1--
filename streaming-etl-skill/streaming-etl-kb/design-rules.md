# Design rules: layers and patterns

Used by streaming-etl-design (to decide) and streaming-etl-assess (to name the current pattern). The rules in §1, §3 (trigger list and deployment form), §4 (reader list), §6, §8 and §9 are computed by `streaming-etl-design/scripts/design.py`; this file documents them. If you change a rule here, change the script in the same edit.

Decide the layers in order §1 → §4, then the pattern (§5–§6). For every layer, first ask: "can we skip this layer?" (P2).
Describe each layer by capabilities, never by product names. Products are chosen later from [landscape/](landscape/).

## §1 Processing mode (input: Q1)

| Largest delay with no loss (Q1) | Mode | Main cost |
|---|---|---|
| `1h+` | Scheduled batch | Not real-time |
| `15min` | Micro-batch or incremental batch | Cannot reach sub-second |
| `1min` | Continuous streaming | Always-on cost; state and progress management |
| `1s` | Continuous streaming with at-least-once + idempotent writes | Transactional writes add at least one progress-save interval of visibility delay (P10) |

Rule: if Q1 is UNKNOWN, assume `1min` (continuous streaming), write the assumption and its check in the report. Never ask the user.

## §2 Log layer — required capabilities

Always required when the mode is streaming:
- Replay from any position.
- Partition by key.
- Retention ≥ the backfill range from Q6 (P16).
- Transactional or idempotent writes.
- Time-based lag metric (P19).

Trade-off axes (state the chosen side for each):
- Latency vs cross-zone cost (object-storage-based logs are cheaper but slower).
- Retention vs storage cost.
- Self-hosted vs managed (P22: if Q7 says no on-call → managed).

## §3 Processing layer — add only if triggered

Add a processing layer if Q5 includes ANY of:
- state (window aggregation, dedup with memory, pattern detection),
- event-time windows,
- multi-stream join,
- cleaning that must happen before data is shared by several consumers.

If none applies → no processing layer. Do the transform in the writer or reader (P2).

Required capabilities when added: event time and watermarks, durable progress snapshots, state compatibility across versions, backpressure, a programming model the team knows (Q7, P22).

Deployment form. Decide this AFTER the pattern (§6). Use the first row that matches:

| Condition | Form | Trade-off |
|---|---|---|
| Chosen pattern is E | Streaming database | One fewer layer; scale must be validated |
| Q7 on-call = no or unknown | Managed processing service | Higher unit price, feature limits, lock-in |
| Otherwise | Separate processing cluster | Full capability; highest operating burden |

## §4 Serving and landing layer (input: Q2)

Pick one row per reader type in Q2. Match the reader type with this list (first match wins):
- First, across all readers: if one table must serve both a live dashboard (row 1) and history readers (row 3), use row 4 for both instead.
- live dashboard, second-level analytics, high-concurrency queries → row 1
- external API, application with fixed queries → row 2
- historical analysis, ad-hoc analyst queries, reports, model training → row 3 (a recomputation alone is not a reader; it is Q6)
- downstream service, alert, any reader that consumes each event → row 5

| Row | Read need | Required capability | Trade-off |
|---|---|---|---|
| 1 | Second-level analytics, high concurrency | Columnar store, continuous ingest from the log, upsert or dedup | Ingest is often at-least-once → needs idempotency or query-time dedup |
| 2 | External API with fixed query paths | Pre-built indexes or pre-aggregation | Low latency, less query flexibility |
| 3 | Long history, shared by several engines, recomputation | Open table format, transactional commits, schema evolution | Minute-level freshness; needs small-file compaction (P11) |
| 4 | One table needs both real-time and full history | Hot tier + open-format cold tier, merged at query time | More components; newer technology |
| 5 | Other services consume each event (downstream service, alert) | No store: each service reads the log with its own consumer group and position | Each consumer must be idempotent (P7); one slow consumer does not block others (P3) |

## §5 Architecture patterns A–F

| Pattern | Flow | Fits | Main trade-off |
|---|---|---|---|
| A. Direct ingest by the store | producer → log → analytics store ingests itself | Stateless, single source | Fewest components; logic tied to the store |
| B. Processing layer + intermediate log | producer → log (raw) → processing → log (curated) → several consumers | Event-time computation; several consumers | Consumers replaceable and replayable; one more hop |
| C. Change capture + shift-left governance | database change log → log (+ schema contract) → processing (clean, merge, upsert) → data product → hot, cold, serving | Many teams share the data; governance needed | Consumers skip re-cleaning; heavier upstream work; needs organisational buy-in |
| D. Land first, transform incrementally | log → open table format → scheduled incremental transforms | Minutes are enough; analytics focus | Cheapest; no second-level results |
| E. Streaming database serves directly | log or changes → continuously maintained materialized results → apps query directly | SQL team; results queried at high rate | One fewer layer; scale must be validated |
| F. Hot tier + cold tier merged at query | processing → real-time hot tier → tiered down to open format → merged at query time | One table needs real-time and full history | More components; newer technology |

## §6 Choosing a pattern (deterministic)

1. Take the matched case IDs from [cases.md](cases.md). Ignore C14 (it inherits the pipeline's pattern). Each case lists "Patterns" in order of preference.
2. Candidate = the first pattern in the list of the lowest-numbered matched case that also appears in the lists of ALL other matched cases.
   If no pattern is common to all: take the matched case with the highest correctness sensitivity (quick table; ties → lowest case number) and use the first pattern in its list. Write "pattern conflict between cases" in the report.
3. Apply these overrides in order (each one may change the candidate):
   1. Processing mode is batch or micro-batch (§1) → D.
   2. No processing layer is triggered (§3) and the candidate is B → A. If the candidate is C or F, keep it and write "processing step omitted (P2)".
   3. Q7 on-call = no or unknown and the candidate is B, C or F → keep the pattern; the stateful parts must be managed services.
4. The comparison lists every pattern A–F with its baseline profile, recommended pattern first. Mark each pattern "fails Q1" using its Latency value. If the recommended pattern fails Q1, write "recommended pattern fails Q1" in section 8 of the streaming-etl-design report.

   | Latency value | Fails Q1 = | Meets Q1 = |
   |---|---|---|
   | `seconds`, `seconds + history` | none | `1s`, `1min`, `15min`, `1h+` |
   | `minutes` | `1s`, `1min` | `15min`, `1h+` |

## §7 Baseline profile (for the trade-off comparison)

Copy these values into the comparison table. Change a value only when a fact from the user's answers (Q1–Q10) or the landscape file contradicts it, and write that fact next to the changed value.

| Pattern | Latency | Run cost | Correctness effort | Operations burden | Flexibility |
|---|---|---|---|---|---|
| A | seconds | low | medium (store must dedup) | low | low |
| B | seconds | high | medium | high | high |
| C | seconds | high | low (contracts upstream) | high | high |
| D | minutes | lowest | low | low | medium |
| E | seconds | medium | medium | medium | medium (SQL only) |
| F | seconds + history | high | medium | high | high |

## §8 Backfill strategy (every pattern must name one, P16)

| Strategy | Requirement | Risk |
|---|---|---|
| Replay the log | Very long log retention | Retention cost |
| Point the streaming logic at the history table | Event-time logic must behave the same on bounded input | Order differs from live data |
| Batch recompute and overwrite | Maintain two code paths | The two paths drift |
| Re-run the ingest for the range | The source (or kept raw files) still holds the range | The source may no longer hold old data |

All four need idempotent output and a shadow target validated before switching.

Choice (computed by design.py, first matching rule):
1. The design has a log layer (streaming mode) AND the largest recompute range is 30 days or less, or unknown → replay the log.
2. No log layer and no processing layer → re-run the ingest for the range.
3. The serving layer uses an open table format (§4 row 3 or 4) → streaming logic on the history table.
4. Otherwise → batch recompute and overwrite.

## §9 Delivery plan (computed by design.py, first matching row)

| Duplicates OK? (Q3) | Loss OK? (Q3) | Q1 | Plan |
|---|---|---|---|
| no | no | `1s` | At-least-once + idempotent sink keyed by a natural key (transactional writes would add ≥ 1 progress-save interval, P10) |
| no | no | other | Exactly-once chain: replayable source + durable progress + transactional or idempotent sink; readers read committed data only (P6) |
| yes | any | any | At-least-once; idempotent sink still recommended (P7) |
| no | yes | any | At-least-once + idempotent sink (P7) |
| unknown, or no with loss unknown | any | any | Exactly-once chain; write the assumption (Q3) |
