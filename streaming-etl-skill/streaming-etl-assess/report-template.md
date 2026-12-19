# Assessment report template

Fill every section. Keep the headings. Write in the user's language, but keep the IDs (P#, C#, Q#), the scores, and the guarantees exactly as the script prints them.
Write only the hand-written parts. Each `{{name}}` marker stays in the file exactly as shown; `assemble` replaces it with the computed block.

```markdown
# Streaming pipeline assessment: <pipeline name>

Assessed: <YYYY-MM-DD>. Sources read: <list of files/folders>. Answers file: <path>.

## 0. In plain words

<3–5 sentences, no jargon: the worst problem, what it can cost the business, and the first fix. Facts and order must match sections 4–6.>

## 1. Data flow and delivery chain

<text diagram, e.g. producer → topic-a → job-x → topic-b → store-y>

{{delivery_chain}}

## 2. Facts (Q1–Q10)

| # | Answer | Source |
|---|---|---|
| Q1 | ... | <file:line / user / UNKNOWN> |
| ... | ... | ... |

{{open_questions}}

## 3. Matched cases

| Case | Why it matches (evidence) |
|---|---|
| C<n> <name> | <file:line> |

## 4. Maturity scores

{{scores}}

## 5. Violated principles

{{violations}}

## 6. Fix list (in priority order)

{{fixes}}

## 7. Architecture note

{{architecture}}
```
