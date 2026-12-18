# Reference: tool checklist, trade-offs, metrics

Tool-agnostic tables that streaming-etl-assess and streaming-etl-design copy from.

## §1 Capability checklist and tool selection

Use this to judge any tool, new or old. Ignore marketing claims.

### Checklist (13 capabilities)

For each tool, answer every row with `yes`, `no`, `partial (<what is missing>)`, or `UNKNOWN`. Every `no` or `partial` is a trade-off to report.

| # | Capability | Question |
|---|---|---|
| 1 | Replay | Can it re-read from any time or position? How long is data kept? |
| 2 | Ordering | Within what scope is order guaranteed (partition, key, global)? |
| 3 | Delivery semantics | How (transactions, idempotency, dedup table)? Under what conditions does it degrade? |
| 4 | Progress and state | Where is it stored? How much is lost on failure? Is it kept across upgrades? |
| 5 | Time semantics | Event time, watermarks, late-data handling? |
| 6 | Backpressure | When downstream slows: queue, drop, or slow upstream? |
| 7 | Schema | Compatibility checks? Evolution rules? |
| 8 | Observability | Time-based lag, processing latency, error rate available? |
| 9 | Recovery | What does recovery time depend on (state size, replay volume)? |
| 10 | Operations | Which components? Who is on call? How are upgrades done? |
| 11 | Lock-in | Open data format? Cost of leaving? |
| 12 | Cost model | What multiplies cost (P24)? |
| 13 | Evidence | Measured under conditions close to our workload (P23)? |

### Tool selection procedure

1. Write the need as capabilities first (from [design-rules.md](design-rules.md) §2–§4). No product names yet.
2. Open the newest `landscape/tools-YYYY-MM.md`. Check its "Verified" date.
   - Date older than 6 months → stop. Tell the user the tool data is stale and recommend running the `streaming-etl-update` skill. Continue only if the user says so, and mark every tool claim "STALE DATA".
3. Shortlist only tools listed in the matching landscape table. Do not add tools from memory. If no listed tool fits, write "no listed tool fits; needs research".
4. Fill the 13-row checklist for each shortlisted tool, using the landscape file as the source. Missing facts → `UNKNOWN`. In the report, list only the rows answered no, partial, or UNKNOWN.
5. Write the verification date and source type (official, vendor, secondhand) next to each tool claim.
6. End with "What to measure on our own workload" (P23): at least latency p99 under peak load (Q4) and recovery time after a killed process (P14).

## §2 Trade-offs

Tool-agnostic. When a design or a fix makes one of these choices, copy the matching row into the report. Do not invent new trade-offs when a row exists.

| Choice | You get | You pay |
|---|---|---|
| Transactional writes | No duplicates, no loss | Visibility delay ≥ one progress-save interval; transaction timeouts to manage |
| At-least-once + idempotent writes | Low latency | Sink must deduplicate; queries may briefly see duplicates |
| Shorter progress-save interval | Lower visibility delay, faster recovery | More overhead; smaller write units (P10, P11) |
| Longer watermark | Fewer dropped late records | Later results; bigger state |
| Shorter state retention | Smaller state, faster snapshots | May delete data needed later to correct results |
| Embedded library | No cluster; low latency for stateless work | Limited ecosystem; recovery rebuilds state from the log |
| Separate processing cluster | Full capability; mature recovery | High operating burden |
| State in remote object storage | Fast scaling and recovery; no local-disk limit | Higher access latency; needs asynchronous execution |
| Object-storage-based log | Low cross-zone cost | Latency rises from tens of ms to seconds |
| More partitions | More parallelism and throughput | More overhead; key order breaks when partitions are added |
| Replay-only (single code path) | One set of logic | Needs very long retention; replay disorder affects time semantics |
| Batch + streaming (two paths) | Batch gives authoritative, corrected results | Two code bases must stay aligned |
| Streaming code reads the history table for backfill | One set of logic; shorter retention | Time semantics on bounded input must match live |
| Log straight into tables (no processing layer) | Simplest | Transforms move later; features limited by the tool |
| Managed service | No on-call | Higher unit price; feature limits; lock-in |
| Transform inside the writer | Fewer components | Logic tied to the writer; replacing it means rewriting |

## §3 Metrics

### SLIs

| Category | SLI | Definition |
|---|---|---|
| Freshness | Data freshness | Now minus the event time of the newest queryable record at the end; or how long the oldest unprocessed record has waited |
| Latency | Per-segment latency p99 | Measured per segment from P20 (created → log → processed → visible). Use p99, not the mean |
| Latency | Time-based lag | Time of the record the consumer is reading minus the time of the newest written record |
| Completeness | Completeness | Records (or partitions) arrived at the end ÷ expected; or reconciliation against source counts |
| Correctness | Duplicate rate, late-drop rate, validation-failure rate, quarantine inflow rate | As named |
| Availability | Effective uptime | Share of time the process runs AND the last N progress saves succeeded |
| Health | Snapshot duration and failures, backpressure, restarts, state size, watermark lag | Trend matters more than absolute value |
| Source side | Unconsumed data retained by the source | E.g. how much database change log is being held |
| Sink side | Write units per commit, average unit size | Compare with P11 |
| Cost | Unit cost, main multipliers | Compare with P24 |

### SLO template

Fill the numbers from Q1 and Q3. Always write both lines (freshness alone hides missing data, P19):

```
Freshness:    the oldest unprocessed record is processed within <N> s, for 99% of a rolling 1 h window.
Completeness: source and destination counts match to 99.9% within <M> min.
```

### Alert rules

Alert on:
- SLO burn rate.
- A trend (lag keeps rising).
- No progress (running but not advancing).

Do NOT alert on single-point resource usage (CPU, memory) alone.

### Example alert rules

Metric names depend on the exporter version. Example SLO: Google Dataflow uses "oldest element processed within 100 s, for 99% of a rolling hour" **[official]**.

```yaml
- alert: StreamFreshnessSLOBurn
  expr: (time() - max(pipeline_probe_last_visible_event_ts)) > 120
  for: 5m
- alert: ConsumerTimeLagRising
  expr: deriv(kafka_consumergroup_group_max_lag_seconds[10m]) > 0 and kafka_consumergroup_group_max_lag_seconds > 60
  for: 10m
- alert: FlinkCheckpointFailing
  expr: increase(flink_jobmanager_job_numberOfFailedCheckpoints[15m]) >= 1
- alert: FlinkJobRestarting
  expr: increase(flink_jobmanager_job_numRestarts[10m]) > 0
```
