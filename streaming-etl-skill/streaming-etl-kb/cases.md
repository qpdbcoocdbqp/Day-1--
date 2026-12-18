# Case library C1–C15

Common streaming scenarios, tool-agnostic. P-numbers refer to [principles.md](principles.md); patterns A–F refer to [design-rules.md](design-rules.md) §5.

## How to match cases

1. Split the pipeline into steps (source → each transform → each sink).
2. For each step, pick the case whose "Scenario" line matches. One pipeline usually matches 2–4 cases.
3. If no case matches a step, write `no matching case` for that step. Do not stretch a case to fit.
4. For each matched case, use all five fields: Ask first, Key difficulties, Common mistakes, Acceptance, Principles.

## Quick table

| # | Case | State need | Correctness sensitivity | Patterns (preferred first) | Most common mistake |
|---|---|---|---|---|---|
| C1 | Real-time metrics and window aggregation | medium (windows) | medium | B, A | Processing time used; an idle partition stalls the window |
| C2 | Database change sync (CDC) | low–medium | high | C, D | Deletes not handled; source log fills the disk |
| C3 | Event ingestion into a lake | low | medium | D | Commits too frequent → many small files |
| C4 | Stream enrichment with dimensions | medium (dimension cache) | medium | B, C | Whole dimension table put into join state |
| C5 | Multi-stream join | high | high | B | No time bound → state grows forever |
| C6 | Deduplication | medium–high | high | A, B | Dedup window shorter than the re-send range |
| C7 | Anomaly detection and alerting | medium | high (missed or false alerts) | B, E | Alerts not idempotent → duplicates on replay |
| C8 | User sessionization | medium–high | medium | B | Session gap conflicts with the watermark |
| C9 | Real-time features (model inputs) | medium–high | high (training/serving skew) | C, F | Online and offline use different logic |
| C10 | Service event integration (outbox) | low | very high | C | Dual write to database and message system |
| C11 | Continuously updated rankings and materialized results | high | medium | E, B | Downstream cannot apply retractions or updates |
| C12 | Device and telemetry data | medium | medium | B, D | Device clocks trusted; late uploads dropped |
| C13 | Incremental index sync (search, vector, or graph) | low–medium | high (missed deletes) | C | Only inserts handled, not deletes |
| C14 | Backfill and recomputation | inherits | high | inherits from the pipeline it backfills | Overwriting production output directly |
| C15 | Routing and fan-out | none | medium | A | Heavy engine deployed for stateless work |

Correctness sensitivity order (for tie-breaks): very high > high > medium > low.

---

## C1. Real-time metrics and window aggregation
- **Scenario**: transaction volume, orders per minute, API error rate, emitted in fixed or sliding windows.
- **Ask first**: Window length? How soon must results be visible (Q1)? Must late data correct already-emitted results?
- **Key difficulties**:
  - Use event time (P8). With idle partitions, set an idle timeout or the watermark stops.
  - Key the output by window start + dimensions; writes must be idempotent (P7).
  - For long time ranges, combine small windows at read time; do not keep long windows in the stream.
- **Common mistakes**: processing time; sliding-window step too fine (state and output explode); at-least-once sink without dedup.
- **Acceptance**: window results match a batch recompute; late-drop rate; freshness ≈ window length + watermark delay.
- **Principles**: P7, P8, P10, P19.

## C2. Database change sync (CDC)
- **Scenario**: copy inserts, updates and deletes from a transactional database to an analytics store, lakehouse, or another service.
- **Ask first**: Full history or latest state only? How are deletes represented (soft or hard)? How often does the source schema change? Is reading the database or its change log allowed at all? (Licences, managed services, or specific column types can forbid it or need an extra licence; if forbidden, use application events (C10) or the source system's official interface.)
- **Key difficulties**:
  - **Initial snapshot must join the change stream seamlessly**: no change lost or applied twice during the snapshot.
  - **Source-side retention**: when the consumer stops, the source database keeps unconsumed change log and can fill its disk. Set a limit, monitor it, send heartbeats (source-side SLI in [reference.md](reference.md) §3).
  - **The destination must support upsert and delete** by primary key; changes for one key must stay in order (P12: partition by primary key).
  - Schema changes need the strictest compatibility rule (P17).
  - When removing a pipeline, also remove the source-side subscription; an orphan keeps holding the log.
- **Common mistakes**: deletes not handled; analytics tables built directly on the raw change stream without converting to upsert semantics; big-table snapshot scheduled at peak hours.
- **Acceptance**: per-table row counts and checksums match between source and destination, checked periodically (not only at launch); source-side retention; end-to-end latency.
- **Principles**: P6, P7, P12, P16, P17.

## C3. Event ingestion into a lake
- **Scenario**: clickstream, application logs, tracking events landed as-is or lightly cleaned into an open table format.
- **Ask first**: Are minutes enough? Which columns do queries filter on (decides partitioning and sort)? Retention?
- **Key difficulties**:
  - Commit frequency vs file size (P11); schedule compaction and snapshot expiry.
  - Do not over-partition; repartitioning before writing is cheaper than compacting later.
  - Skip the processing layer if possible (P2); move cleaning to batch or incremental transforms (pattern D).
- **Common mistakes**: commits too frequent → small-file explosion; partitions too fine; no compaction schedule.
- **Acceptance**: average file size and file count trend; freshness; count reconciliation with the source.
- **Principles**: P2, P5, P11, P24.

## C4. Stream enrichment with dimensions
- **Scenario**: attach user tier, product category, region, etc. to events.
- **Ask first**: Dimension size? Change rate? Need the value at event time or the current value?
- **Key difficulties**:
  - **Point-in-time correctness**: value at event time → temporal join (match dimension version by event time); current value → lookup with cache.
  - Small dimension → broadcast to every worker. Large dimension → external lookup with cache; watch cache expiry and load on the external system.
  - Dimension arrives after the event: wait, emit then correct, or mark as not enriched.
- **Common mistakes**: regular join against a dimension change stream (whole table in state, P9); synchronous external database call per event (backpressure, P13).
- **Acceptance**: enrichment rate (share of events enriched); external lookup latency and hit rate.
- **Principles**: P8, P9, P13.

## C5. Multi-stream join
- **Scenario**: match orders with payments, impressions with clicks, requests with responses.
- **Ask first**: Maximum time gap between the two sides? What happens to unmatched records?
- **Key difficulties**:
  - **A time bound is mandatory** (e.g. "click within 30 min of impression"), or state grows forever (P9).
  - Outer joins first emit "unmatched", then update when matched; downstream must handle retractions or updates.
  - When the streams run at different speeds, the slower stream sets the watermark.
- **Common mistakes**: no time bound; state retention shorter than the time bound (matches lost); append-only downstream.
- **Acceptance**: match rate, unmatched-timeout rate, state size trend.
- **Principles**: P8, P9, P13.

## C6. Deduplication
- **Scenario**: at-least-once sources, clients that re-send, upstream replays.
- **Ask first**: Maximum time between duplicates? Is there a globally unique event ID?
- **Key difficulties**:
  - **The dedup time range must cover the re-send time range**; this sets the state size.
  - If the sink can upsert by primary key (idempotent), no in-stream dedup is needed (P2, P7) → pattern A.
  - Without an event ID, use a content hash and accept that identical legitimate events are removed.
- **Common mistakes**: dedup window too short; dedup range based on processing time; dedup state expired before a replay.
- **Acceptance**: primary-key duplicate rate at the output = 0; dedup state size.
- **Principles**: P6, P7, P9.

## C7. Anomaly detection and alerting
- **Scenario**: fraud, threshold alerts, event-sequence patterns (e.g. "5 failed logins then a success").
- **Ask first**: Cost of a missed alert vs a false alert? Allowed delay? Where do alerts go?
- **Key difficulties**:
  - Sequence patterns keep partial-match state per key; set a maximum wait.
  - **Alert output must be idempotent** (carry an alert ID), or replays and recoveries send duplicates.
  - Rules change often: support rule updates without downtime (broadcast rule stream) or safe restarts.
  - Low-latency needs usually choose at-least-once + alert dedup over transactional output ([reference.md](reference.md) §2).
- **Common mistakes**: duplicate alerts after recovery; rule changes wait for a restart; false-positive rate not measured.
- **Acceptance**: detection latency p99; false and missed alert rates (against later labels); duplicate alert count.
- **Principles**: P7, P10, P14.

## C8. User sessionization
- **Scenario**: split user events into sessions by inactivity gap; compute duration and conversion.
- **Ask first**: How long an idle gap ends a session? Is there a maximum session length?
- **Key difficulties**:
  - Sessions extend or merge with new events; a result is final only after "gap + watermark delay".
  - A late event can merge two already-emitted sessions; downstream must accept updates.
  - Hot users (bots, test accounts) create endless sessions; set a maximum and filter (P12 hot spots).
- **Common mistakes**: no session maximum; first emitted result treated as final.
- **Acceptance**: matches batch sessionization; share of over-long sessions.
- **Principles**: P8, P9, P12.

## C9. Real-time features (model inputs)
- **Scenario**: clicks in the last 5 min, spend in the last hour, served to an inference service.
- **Ask first**: Required feature freshness? How is training data produced? Online read latency?
- **Key difficulties**:
  - **Training/serving consistency**: training must use feature values available at event time (point-in-time correct), never future data. Best: one logic produces both online and historical values (pattern C or F).
  - Online store needs low-latency key-value reads; history stored in an open format for training (P4, P5).
  - Feature freshness is itself an SLI (P19).
- **Common mistakes**: two code bases for online and offline (values disagree); training data leaks future information.
- **Acceptance**: online vs offline recompute difference rate; feature freshness; read latency.
- **Principles**: P4, P5, P8, P19.

## C10. Service event integration (outbox)
- **Scenario**: after the order service writes its database, reliably notify inventory, notification, and other services.
- **Ask first**: Must events match database state exactly? Can consumers handle duplicates?
- **Key difficulties**:
  - **No dual writes** (database and message system separately): either side can fail. Write business data and an event row (outbox table) in the same database transaction, then ship the outbox with change capture (C2).
  - Consumers must be idempotent: record processed event IDs (P7).
  - The event schema is an external contract (P17).
- **Common mistakes**: dual write; events carry only an ID, so consumers read a newer state when they look it up; outbox table never cleaned.
- **Acceptance**: lost events = 0 (reconciliation); duplicate effects in consumers = 0 (a duplicate delivery may arrive, but the ID check skips it); end-to-end latency.
- **Principles**: P6, P7, P17.

## C11. Continuously updated rankings and materialized results
- **Scenario**: live leaderboard, latest stock per product, cumulative spend per user.
- **Ask first**: How does the reader query? Is eventual consistency acceptable?
- **Key difficulties**:
  - Results are continuously **retracted and updated**; downstream must upsert by primary key, or stale values pile up.
  - Top-N results: one input can trigger many updates (output amplification).
  - If the write key differs from the result's primary key, the system must re-order conflicts; throughput can collapse.
  - If results are queried at high rate, a streaming database (pattern E) removes one layer.
- **Common mistakes**: append-only downstream; no limit on N or on state retention; wrong write key.
- **Acceptance**: matches batch recompute; output amplification factor; state size.
- **Principles**: P2, P7, P9.

## C12. Device and telemetry data
- **Scenario**: IoT sensors, vehicles, equipment metrics.
- **Ask first**: How long can devices be offline? Are device clocks trustworthy? Is downsampling needed?
- **Key difficulties**:
  - **Disorder and heavy lateness**: a device back online uploads hours of data at once. One device must not hold back the watermark, and its upload must not be dropped entirely (P8).
  - Device clocks can be wrong: reject or correct future timestamps.
  - Many devices with small volume each: partitioning by device ID needs care with hot spots and state count.
  - Raw data goes to the cold path; downsampled results to the hot path (P4).
- **Common mistakes**: trusting device clocks; a global watermark held back by a few devices; late uploads dropped without counting.
- **Acceptance**: lateness distribution; share of late uploads processed; last report time per device.
- **Principles**: P4, P8, P12.

## C13. Incremental index sync (search, vector, or graph)
- **Scenario**: when documents or products change, update a search, vector, or graph index for retrieval or RAG.
- **Ask first**: How far behind may the index be? How fast must deletes and permission changes take effect?
- **Key difficulties**:
  - **Deletes and permission changes matter more than inserts**: a missed delete shows users content they must not see. The source must emit delete events (C2).
  - Write to the index with idempotent upsert by document ID; when a document is split into chunks, delete old chunks before writing new ones.
  - Expensive transforms (e.g. embeddings): rate-limit, batch, and cache, so external-service backpressure cannot stall the pipeline (P13).
  - Changing the model or chunking = full recompute: build a shadow index, validate, then switch (P16).
- **Common mistakes**: only inserts handled; old chunks left after updates; rebuilding in place on the production index.
- **Acceptance**: index vs source difference count (inserts and deletes); index freshness; external-service error rate.
- **Principles**: P7, P13, P16.

## C14. Backfill and recomputation
- **Scenario**: a logic bug was fixed, a field was added, or a model changed; history must be recomputed.
- **Ask first**: How long a range? Is the history still available (P16)? Must production output keep serving during the recompute?
- **Key difficulties**:
  - Write the backfill to a **shadow target**, validate, then switch atomically (rename table, swap alias, swap partition).
  - Reading from history changes the order; re-validate event-time logic (watermarks, windows).
  - Isolate backfill resources from live processing.
  - Output must be idempotent: partition overwrite or primary-key upsert (P7).
  - Validation compares the shadow output with production: schema, row counts, duplicates and keys, null rates, value distributions, row-level differences. "Cannot decide" counts as a failure.
- **Common mistakes**: overwriting production output directly; forcing the live pipeline to read history (live latency collapses); no reconciliation with live results after the backfill.
- **Acceptance**: shadow output matches expectation (or a batch recompute); all SLIs normal before and after the switch.
- **Principles**: P7, P14, P16.

## C15. Routing and fan-out
- **Scenario**: send DIFFERENT subsets of events to different consumers by type, tenant, or region; filter or mask sensitive fields. Not for delivering the same events to several services (that is C10, or plain consumers of the log).
- **Ask first**: Is a separate processing layer really needed?
- **Key difficulties**:
  - Stateless work belongs in the writer, the reader, or a lightweight process, not in a stateful engine (P2).
  - Mask personal data before it enters shared data (P17, shift left).
  - With several consumers, one consumer's failure must not affect the others: consume independently, or go through a durable log (P3).
- **Common mistakes**: a heavy engine for simple routing; one broken consumer stalls all of them.
- **Acceptance**: sum of routed counts = input count; each consumer's latency is independent.
- **Principles**: P2, P3, P17.

---

## Combination examples

- **E-commerce live operations dashboard**: C2 (order CDC) → C4 (product dimensions) → C1 (revenue per minute) → C11 (best-seller ranking).
- **Risk control**: C10 (transaction events) → C6 (dedup) → C9 (real-time features) → C7 (rules and model decisions).
- **RAG knowledge base live sync**: C2 (document CDC) → C13 (chunk, embed, upsert and delete) → C14 (shadow index on model change).
- **IoT monitoring**: C12 (telemetry) → C1 (downsampled aggregation) → C7 (threshold alerts) → C3 (raw data into the lake).

## Rules for adding a case (human decision only)

A new case is added only if all three hold:
1. It appears across industries and tools.
2. It has at least one key difficulty that no existing case covers.
3. It has a measurable acceptance metric.

Company-specific examples go to [landscape/evidence.md](landscape/evidence.md), not here.
