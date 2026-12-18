# Evidence log

Append-only. Real-world facts that support or challenge a principle (P#) or case (C#). Written by the `streaming-etl-update` skill.

## Entry format

```
- <YYYY-MM-DD> | <source> (<stance>) | <one-sentence fact, with numbers from the source> | <P#/C# affected> | <status> | <link>
```

- `stance`: official, vendor, practitioner, independent, academic, personal, secondhand.
- `status`:
  - `confirmed`: the stance is official, practitioner, independent, academic, or personal, OR another entry from a different source supports the same point.
  - `unconfirmed`: a single vendor or secondhand source. It needs a second source.
  - The full rule is the status table in streaming-etl-update/classify.md.
  - `PROPOSAL`: the fact suggests changing a principle or case. A human must decide. Never edit principles.md or cases.md directly.
- Write "same source" in place of a link only if the previous entry has the same link.

## 2026-12

- 2026-12-09 | Debezium (official) | After a redo log switch during a read, the Oracle connector skipped 107 of 9.4 M rows. It kept running and logged one warning. A user found the gap by comparing table and topic key by key | P21; C2 acceptance (reconcile periodically, not only at launch) | confirmed | <https://debezium.io/blog/2026/12/09/oracle-transaction-buffer/>
- 2026-12-09 | Debezium (official) | In a `ROLLBACK TO SAVEPOINT` test, 289,939 of 300,000 rolled-back rows were emitted (the bug exists since at least 3.6.3). When Oracle abandons a LOB statement and no re-run is found, the connector keeps the abandoned attempt with a warning: it prefers extra over missing | P6, P7, C2 | confirmed | same source
- 2026-12-09 | Debezium (official) | Before commit, changes wait in the connector buffer (on heap by default; Ehcache and Infinispan keep them off heap). The buffer grows with the size of open transactions | P9; candidate C2 difficulty "long transactions" | PROPOSAL (needs a second source) | same source
- 2026-11-28 | Debezium (official) | An initial snapshot of a large database can run for hours and fail silently (tables without a primary key skipped, permission errors). The Platform shows no ETA on purpose and records a silent snapshot as "unknown" | P21; C2 "initial snapshot must join the change stream" | confirmed | <https://debezium.io/blog/2026/11/28/snapshot-progress-monitoring-in-debezium-platform/>
- 2026-12-14 | Debezium (official) | Postgres → graph database sync: snapshot and streaming use the same idempotent merge logic; DDL is not handled automatically (manual mapping change and data fix); decimal precision must be decided by data meaning | C13 (derived stores include graphs), P7, P17 | confirmed | <https://debezium.io/blog/2026/12/14/neo4j-graph-rag/>
- 2026-03-25 | Rippling (practitioner) | A MongoDB → Aurora CDC job keyed by tenant ID let large tenants saturate one subtask; average CPU was 44%. Keying by source partition raised CPU to 90%, cut processing time 27%, and saved about $1 M/year (claimed). Small integer keys clustered after hashing (10 IDs → 5 subtasks) | P12, P13, P24 | confirmed | <https://www.rippling.com/blog/eliminating-data-skew-in-flink>
- 2026-12-09 | Eon (vendor, with open benchmark) | 600 billion events/day into Iceberg: tenant keying caused skew, so checkpoints waited for the slowest task. Data was visible only at commit, so freshness was stuck at 2–4 min. Every commit added metadata, and compaction competed with ingest for commits | P10, P11, P13 | confirmed (skew also reported by Rippling) | <https://www.eon.io/blog/forget-everything-you-know-about-ingestion-engines>
- 2026-11 | Datadog (practitioner) | Metrics aggregation went through three generations. After durable correctness (partial aggregates, duplicates, late data) moved into storage-side merging, the streaming layer restarts at the live edge without restoring hours of state | P9, P7, P14 | confirmed | <https://www.datadoghq.com/blog/engineering/how-we-scaled-metrics-aggregation/>
- 2026-11-23 | Grab (practitioner) | CI proves code runs, not that data is right. Candidate output is compared with the production table (schema, counts, duplicates and keys, null rates, value statistics, row diffs). "Inconclusive" counts as failure, and a code change invalidates the verdict | P16, C14 | confirmed | <https://engineering.grab.com/how-grab-built-scarlet-blog>
- 2026-11-24 | Aiven (vendor) | When all in-sync replicas of a partition are lost, Kafka stays offline by default rather than lose data; in a real disaster, operators usually choose availability. Decide per topic in advance (clicks may be lost, transactions may not) and write a disaster-recovery plan | P6, P14, P18 | unconfirmed | <https://aiven.io/blog/kafka-unclean-leader-election>
- 2026-11-18 | Capital One (practitioner) | Batch fits: more than a day of history, a full day needed for completeness, joins over large time ranges. Streaming fits: per-record transforms, live calls to external services. Producers must agree unique IDs with consumers so consumers can deduplicate | P1, P4, C6 | confirmed | <https://medium.com/capital-one-tech/a-modern-dilemma-consume-data-from-a-stream-or-a-lake-296bbb354094>
- 2026-12-02 | Kai Waehner (vendor) | SAP databases are rarely read directly: the HANA runtime licence covers use through SAP applications only, and direct third-party SQL usually needs a costlier full-use licence. RISE does not expose the database, and raw tables lack business meaning outside the application | C2 "ask first": is reading the database or its change log allowed? (written; second source: Debezium Oracle JSON columns need a GoldenGate licence) | confirmed | <https://www.kai-waehner.de/blog/2026/12/02/sap-kafka-integration-one-architecture/>
- 2026-11 | Thomas Neumann (academic) | An AI-generated database claimed 22–61× over Umbra on TPC-H, using per-query precomputation and hard-coded data-generator patterns. Sanity check: data read ÷ memory bandwidth is a physical lower bound, and faster claims are not credible | P23 | confirmed | <https://databasearchitects.blogspot.com/2026/11/next-level-benchmarking-overfitting.html>
