# Assessment report template

Fill every section. Keep the headings. Write in the user's language, but keep the IDs (P#, C#, Q#), the scores, and the guarantees exactly as the script prints them.
Parts marked COMPUTED are pasted from `python -I scripts/assess.py score <answers file>` without changes.

```markdown
# Streaming pipeline assessment: <pipeline name>

Assessed: <YYYY-MM-DD>. Sources read: <list of files/folders>. Answers file: <path>.

## 1. Data flow and delivery chain

<text diagram, e.g. producer → topic-a → job-x → topic-b → store-y>

<COMPUTED: "Delivery chain" block>

## 2. Facts (Q1–Q10)

| # | Answer | Source |
|---|---|---|
| Q1 | ... | <file:line / user / UNKNOWN> |
| ... | ... | ... |

<COMPUTED: "Open questions" block>

## 3. Matched cases

| Case | Why it matches (evidence) |
|---|---|
| C<n> <name> | <file:line> |

## 4. Maturity scores

<COMPUTED: "Maturity scores" block>

## 5. Violated principles

<COMPUTED: "Violated principles" block>

## 6. Fix list (in priority order)

<COMPUTED: "Fix list" block>

## 7. Architecture note

<COMPUTED: "Architecture note" block>
```
