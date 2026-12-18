# Classifying digest items

Apply to every `- [ ]` line in the digest's "New items" section. Skimmed items need no class.

## Decision tree (stop at the first "yes")

Read only the title first. Open the article only where a step says "read".

1. Is the title only a version tag that contains `rc`, `alpha`, `beta`, `cr`, `-m<digit>`, or `snapshot` (case-insensitive), with no other words? Example: `release-2.4.0-rc2`, `3.9.3-rc1`.
   → `ignore (pre-release tag)`.
2. Is it a security notice (CVE, vulnerability, mitigation)?
   → read the article. Class `landscape`. Record affected versions, fixed versions, and mitigation. Then check whether the repo's own versions are affected (see SKILL.md step 7).
3. Is it a release announcement?
   - Final version (no rc/alpha/beta/cr in the number) → `landscape`. Write version and date in the version table. Read the article only to list breaking changes.
   - Pre-release announcement (e.g. "3.8.0.Beta1 Released") → read it. Class `landscape`. In the version table write only `<next version> in progress (<pre-release> <date>)`. Write breaking changes and data-correctness fixes in §2.
4. Is it a project's own engineering process (CI, code style, static analysis, website)?
   → `ignore (project process)`.
5. Is it a monthly link roundup or digest?
   → read it. Class `roundup`. Pick at most 10 linked articles that match the keyword set `streaming` in sources.json AND report one of: an incident, a migration, a measurement, a version or licence change. List them in the digest's "Follow-up reads" section (create `## Follow-up reads (from <source>, <date>)` at the end of the digest if it is absent), then classify each with this same tree.
6. Does the article report a measurement, incident, migration, or failure with concrete numbers or a concrete bug?
   → read it. Find the principle or case it supports or challenges using the topic table below. Class `evidence P#/C#`.
7. Does the article describe a new feature, default, deprecation, licence change, or deployment option of a tracked tool?
   → `landscape`.
8. Otherwise (opinion, trend piece, marketing, demo without measurements, unrelated topic)
   → `ignore (<one of: opinion, marketing, demo, off-topic>)`.

## Topic → principle/case table (for step 6)

| Topic words in the article | Principles | Cases |
|---|---|---|
| latency requirement, batch vs stream | P1, P4 | — |
| extra layer, simplify, remove component | P2 | C15 |
| exactly-once, duplicates, at-least-once, transactions | P6, P7 | C6, C10 |
| watermark, late data, event time, out-of-order | P8 | C1, C8, C12 |
| state size, TTL, RocksDB, state backend, restore | P9, P15 | C5 |
| checkpoint interval, commit interval, freshness | P10, P11 | C3 |
| small files, compaction, commit metadata | P11 | C3 |
| partition count, key skew, hot key, tenant | P12, P13 | — |
| backpressure, slow consumer, bottleneck | P13 | C4 |
| failover, disaster recovery, drills, leader election | P14 | — |
| upgrade, savepoint, schema of state | P15 | — |
| backfill, replay, recompute, shadow, retention | P16 | C14 |
| schema, contract, compatibility, DDL | P17 | C2 |
| bad records, dead letter, quarantine | P18 | — |
| SLO, lag in seconds, freshness metric | P19, P20 | — |
| reconciliation, silent data loss, probe, "running but wrong" | P21 | C2 |
| on-call, managed service, operations burden | P22 | — |
| benchmark, performance claim | P23 | — |
| cost, cross-zone traffic, savings | P24 | — |
| CDC, change log, replication slot, snapshot | — | C2 |
| outbox, dual write | — | C10 |
| search index, vector index, graph sync | — | C13 |

If no row matches → `ignore (off-topic)`.

## Status of an evidence entry

Check the rows in order; the first match wins.

| Source stance | Another entry with a different source supports the same point? | Status |
|---|---|---|
| any | The fact contradicts a principle's Rule, or suggests a new case or a new key difficulty | `PROPOSAL` |
| official, practitioner, independent, academic, personal | — | `confirmed` |
| vendor or secondhand | yes | `confirmed` |
| vendor or secondhand | no | `unconfirmed` |

## Writing the class in the digest

Replace `- [ ] ... — class: ` with `- [x] ... — class: <class>; <file written, or "digest only">`.

Examples:
- `- [x] 2026-12-15 release-2.4.0-rc2 <...> — class: ignore (pre-release); digest only`
- `- [x] 2026-12-09 Apache Flink 2.2.2 Release Announcement <...> — class: landscape; tools-2026-12.md §1`
- `- [x] 2026-03-25 Eliminating Data Skew in Flink <...> — class: evidence P12, P13, P24; evidence.md`

If the article cannot be fetched or read: keep `- [ ]` and add `— class: UNREAD (<reason>)`.
