# Principles P1–P24

Tool-agnostic rules for streaming data pipelines. No product names here: tool facts live in [landscape/](landscape/).

How to use a principle:
- **Rule**: what must be true.
- **Check**: a yes/no question. Answer "no" = the principle is violated. Answer "unknown" = write UNKNOWN; do not guess.

---

## Requirements and architecture

**P1. Pick the slowest processing mode that meets the cost of delay.**
- Rule: Ask "what is lost if the result is 15 minutes late?" If nothing is lost, do not stream. Faster modes cost more to run, to hold state, and to debug.
- Check: Is the business cost of delay written down (not just "real-time")?

**P2. Every extra layer adds a failure point and a semantic translation. Remove layers you do not need.**
- Rule: Stateless transforms belong in the writer or the reader. Add a separate processing layer only for state, event-time windows, or multi-source joins.
- Check: Can every component state what would break if it were removed?

**P3. Decouple producers and consumers with a durable log.**
- Rule: A replayable log lets you swap or recompute consumers and isolates failures. Cost: one more hop and one more copy of the data.
- Check: When a consumer fails, does the producer keep working? Can a consumer be replaced without changing the producer?

**P4. Split hot and cold paths from the same governed data.**
- Rule: Second-level queries and long history have conflicting storage needs. Serve them from separate stores fed by the same validated data.
- Check: Are real-time and historical results produced from the same validated data, and do their numbers reconcile?

**P5. Prefer open storage formats.**
- Rule: Data in an open table format survives tool changes better than data in a product's internal format.
- Check: If the processing or query engine is replaced tomorrow, can the data stay where it is?

## Correctness

**P6. End-to-end delivery semantics equal the weakest segment.**
- Rule: Exactly-once needs all three: a replayable source, durably saved progress, and a transactional or idempotent sink. If any one is missing, the pipeline is at-least-once and downstream must deduplicate.
- Check: Is the guarantee written for each segment (source → processing → sink)? If any segment is unclear, the pipeline is NOT exactly-once.

**P7. Idempotency is the precondition for every repair.**
- Rule: Retry, replay, backfill, and re-sending from quarantine all assume "writing the same record twice gives the same result". Use natural-key upsert, whole-partition overwrite, or a dedup key.
- Check: If the same input is processed twice, is the output unchanged?

**P8. Compute on event time; completeness and latency trade against each other.**
- Rule: Waiting longer gives more complete results but later. Set the waiting bound (watermark) from the measured out-of-order distribution. Data later than the bound must have an explicit destination: drop and count, side output, or later correction.
- Check: Is the late-data ratio measured? Is there a defined destination for data past the bound?

**P9. State is a liability.**
- Rule: Bigger state means slower snapshots, slower recovery, harder upgrades. Define for every state: a size limit (retention), whether it can be rebuilt, and whether it survives version changes. Retention that is too short can delete data needed later to correct results.
- Check: Is state size graphed over time? Does every state have a retention with a stated reason?

## Reliability and change

**P10. The progress-save interval controls three things at once.**
- Rule: It sets (1) visibility delay of transactional writes, (2) the amount of work redone after a failure, (3) system overhead. Shorter = fresher and faster recovery, but more overhead and smaller write units.
- Check: Is the interval value derived from the latency SLO?

**P11. Smaller commits mean more fragments.**
- Rule: Small commits make data visible sooner but create many small files or segments that need compaction later. Compaction conflicts with writes. Repartitioning data before writing is usually cheaper than compacting afterwards.
- Check: Are average write-unit size and count tracked over time? Is there a compaction schedule with a known failure rate?

**P12. Order holds only within a partition.**
- Rule: Parallelism, ordering, and hot spots constrain each other. Changing the partition count moves keys and breaks ordering. A hot key makes one partition the bottleneck.
- Check: Is the partition count derived from (target throughput ÷ measured per-partition throughput) plus growth margin? Is the key distribution checked for skew?

**P13. Backpressure travels upstream; total speed equals the slowest segment.**
- Rule: When processing slows, the symptom appears elsewhere (rising lag, slower snapshots). Find the slowest segment; do not judge by the end result only.
- Check: Can the team name the current slowest segment?

**P14. An unrehearsed recovery is no recovery.**
- Rule: Drills must kill processes mid-run, delete local state, and restart log nodes, then verify no duplicates and no loss, and measure recovery time.
- Check: Is there a recorded drill result, with a date?

**P15. Keep state compatible across changes.**
- Rule: Every stateful step needs a stable identifier. Before a planned change, take a snapshot and confirm it completed before stopping. After restore, compare state size: a sudden drop means state was lost. Do not delete the old snapshot until the new version has saved progress once.
- Check: Is the upgrade procedure written down and rehearsed?

**P16. Replay depends on retention; backfill needs a bounded source, idempotent output, and shadow validation.**
- Rule: To recompute N days, the log or history store must keep N days. Write backfills to a shadow target, validate, then switch. Replay from history has a different order than live data: re-validate event-time logic.
- Check: Is there a concrete procedure to recompute data from three months ago?

## Data quality and governance

**P17. A schema is a contract between producers and consumers.**
- Rule: Make only compatible changes (add nullable fields). Validate before data enters a shared pipeline; earlier is cheaper. Shared data such as CDC streams needs the strictest compatibility rule.
- Check: Where is an incompatible schema change blocked: CI, the writer, or only when a consumer breaks? (Only "CI" or "writer" passes.)

**P18. Bad data needs a strategy chosen in advance.**
- Rule: Three strategies: stop, skip and count, or send to quarantine. A quarantine needs an owner, retention longer than the source, a size alert, and a rehearsed re-send procedure. An unwatched quarantine is delayed data loss.
- Check: Is it written down what happens when one malformed record arrives?

## Measurement

**P19. Measure in time, not record counts; set SLOs on what users see.**
- Rule: "N records behind" is hard to read; "N seconds behind" is meaningful. SLOs cover freshness, completeness, and correctness. Always pair freshness with completeness: half the data arriving on time still looks fresh.
- Check: Do alerts fire on SLO burn rate (not on CPU)?

**P20. Measure latency per segment.**
- Rule: At least four segments: created → in the log → processed → visible downstream. Different tuning changes different segments.
- Check: Is a timestamp set at the source and carried to the end?

**P21. Measure end-to-end results with synthetic probes.**
- Rule: Send a timestamped test record at a fixed rate and measure when it becomes queryable at the end. Verify with the actual data at the end, never with a job status that says "running".
- Check: Is there a probe? Would "running but not progressing" be detected?

## Decision discipline

**P22. Operational capacity is a hard limit.**
- Rule: If nobody can be on call for a stateful distributed system, choose a managed service or a simpler architecture. This outweighs performance differences.
- Check: Is there a named person who can restore from a snapshot at 3 a.m.?

**P23. Someone else's benchmark is not your workload.**
- Rule: Vendor numbers and papers hold only under their conditions. Measure performance and cost with your own data shape, traffic, and failure scenarios.
- Check: Was every number in the recommendation measured on our workload? (Quoted numbers must say "quoted" and list what to measure.)

**P24. Know what multiplies cost.**
- Rule: Common multipliers: always-on resources (running at low traffic), cross-zone replication traffic, state storage, request counts from small units, replay and backfill volume.
- Check: Are the top three cost items known, and which of them doubles when traffic doubles?
