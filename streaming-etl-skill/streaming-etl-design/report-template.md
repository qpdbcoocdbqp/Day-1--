# Design report template

Fill every section. Keep the headings. Write `UNKNOWN` where a fact is missing. Parts marked COMPUTED are pasted from `python -I scripts/design.py decide <answers file>` without changes. Write in the user's language, but keep IDs (P#, C#, Q#, pattern letters).

~~~markdown
# Streaming pipeline design: <name>

Designed: <YYYY-MM-DD>. Tool data verified: <date from the tools file> <add "STALE DATA" if older than 6 months>.

## 1. Requirements (Q1–Q10)

| # | Answer | Source |
|---|---|---|
| Q1 | ... | user / UNKNOWN |
| ... | ... | ... |

Matched cases: C<n>, C<n>, ...

## 2. Decisions

<COMPUTED: "Decisions" block from design.py, including Notes>

## 3. Case requirements

| Case | Key difficulty | How this design handles it |
|---|---|---|
| C<n> | <copied from cases.md> | <one sentence> |

## 4. Tools (verified <date>)

| Layer | Tool | Capability gaps (no / partial / UNKNOWN rows) | Source type |
|---|---|---|---|
| ... | ... | ... | official / vendor / secondhand |

## 5. Comparison

<COMPUTED: "Comparison" block from design.py>

Trade-offs accepted (rows from reference.md §2):
- <choice> — get: <...>; pay: <...>

## 6. Acceptance SLOs

```
Freshness:    ...
Completeness: ...
```
Case acceptance metrics: <list from each matched case>.

## 7. Rollout steps (each one reversible)

1. ...

## 8. Measure before committing (P23)

- Latency p99 at peak load (Q4 peak = <value or UNKNOWN>).
- Recovery time after killing a stateful process (P14).
- <COMPUTED: "Ask the user once" and "UNKNOWN inputs" blocks>
- <every NOT HANDLED from section 3>
~~~
