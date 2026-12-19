# Questions Q1–Q10

Answer these from the request, code, config or metrics. Never ask the user: assume they cannot answer. They are ordered by how much they change the conclusion.

Rules:
- Take each answer from code, config, metrics, or the user. Write the source next to the answer.
- If the sources do not say, write `UNKNOWN (needs measurement)` and let the script apply its default (design) or leave it open (assess). Never guess a number.

| # | Question | Answer format | Feeds |
|---|---|---|---|
| Q1 | What is lost if the result is 1 s, 1 min, 15 min, or 1 h late? | The largest delay with no loss: `1s` / `1min` / `15min` / `1h+`. A value between buckets goes to the next smaller bucket (5 min → `1min`) | Processing mode ([design-rules.md](design-rules.md) §1), P1 |
| Q2 | Who reads the result, and how (dashboard, external API, alert, model feature, downstream service, historical analysis)? Read rate and concurrency? | List of readers with read rate | Serving layer ([design-rules.md](design-rules.md) §4), P4 |
| Q3 | Are duplicates acceptable? Is small loss acceptable? Is reconciliation required? | `dup: yes/no`, `loss: yes/no`, `reconcile: yes/no` | Delivery semantics, P6, P7 |
| Q4 | Average and peak throughput, record size, key distribution, out-of-order degree, updates and deletes? | Numbers with units; `updates/deletes: yes/no` | Partitions, watermark, state, upsert need, P8, P12 |
| Q5 | Transform type: stateless, window aggregation, multi-stream join, pattern detection, or model inference? Estimated state size? | One or more types; state size or UNKNOWN | Processing layer needed? ([design-rules.md](design-rules.md) §3), P2, P9 |
| Q6 | How often is recomputation needed, over what range? How long is history kept? | `every <period>, range <duration>, retention <duration>` | Backfill strategy, retention, P16 |
| Q7 | Which programming model does the team know (SQL, JVM, Python)? Is anyone on call? | Languages; `on-call: yes/no` | Managed vs self-hosted, complexity limit, P22 |
| Q8 | Where is it deployed? Is cross-zone traffic billed? Budget? | Platform; `cross-zone billed: yes/no`; budget or UNKNOWN | Cost structure, P24 |
| Q9 | Schema management, personal data, retention or deletion regulations? | `schema registry: yes/no`; `PII: yes/no`; rules | Contracts and governance, P17 |
| Q10 | What is the most frequent incident today? | One sentence, or `none / new system` | Fix priority |
