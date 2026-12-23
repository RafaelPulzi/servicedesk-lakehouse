# Public contract: `fact_tickets`

**Status:** stable. **Applies from:** 2.0.0.

`fact_tickets` is this project's public interface. You are expected to write SQL
against it, build marts on top of it, and point BI tools at it. Everything on
this page is a promise: it does not change without a major version bump.

Everything *not* on this page is an internal detail of the core. It can change
in any release, without notice.

> This page is generated-adjacent, not generated: the column list below is
> checked against the running pipeline by `tests/test_public_contract.py`. If
> the two disagree, the test fails. A column you read here is a column the
> pipeline actually produces.

## Grain

One row per ticket, at its **current state** as of `reference_date`.

Bronze keeps every version of every ticket ever exported (append-only, ADR
0002); silver reduces that history to the latest version of each ticket; the
fact carries that latest version plus backlog measures. So `fact_tickets` is
*not* a history table and will not answer "what did this ticket look like in
March". For that, read bronze — and bronze is **not** part of this contract.

## Columns

Types are Spark types. "Null when" describes the only cases where the column is
null; anything else is a bug worth reporting.

### Identity and time

| Column | Type | Meaning | Null when |
|---|---|---|---|
| `ticket_id` | `string` | The ticket's identifier in the source system. Unique across the table — enforced by the quality gate, which stops the pipeline rather than publish duplicates (ADR 0001). | never |
| `opened_at` | `timestamp` | When the ticket was opened. | never |
| `closed_at` | `timestamp` | When the ticket was closed. | the ticket is not closed yet |
| `opened_date` | `date` | `opened_at` truncated to the day. Present so daily series don't have to re-derive it. | never |
| `cycle` | `string` | The monthly cycle the ticket is attributed to, as `yyyy-MM`. **Which timestamp anchors it is configurable** (`cycle.anchor`: `opened` or `closed`). Under `anchor: closed`, tickets that are still open have no closing date and therefore no cycle. | `cycle.anchor` is `closed` and the ticket is still open |
| `reference_date` | `timestamp` | The "as of" instant for the whole table: the latest `export_date` present in the data. Every backlog measure is taken against this, not against the time the pipeline ran — so re-running the pipeline on the same data gives the same numbers. | never |

### Ticket attributes

| Column | Type | Meaning | Null when |
|---|---|---|---|
| `channel` | `string` | How the ticket arrived. Free text from the source; no canonical domain. | the source left it empty |
| `category` | `string` | What the ticket is about. Free text from the source; no canonical domain. | the source left it empty |
| `priority` | `string` | The ticket's priority. The set of accepted values is **not** fixed by this contract: it is whatever your SLA policy declares (`sla_policy`), and the quality gate rejects any value outside it. | never |
| `technician_id` | `string` | Identifier of the technician who handled the ticket. | no technician was assigned |
| `technician_name` | `string` | Display name of that technician. Convenience only — join on `technician_id`, not on this. | no technician was assigned |
| `site` | `string` | Where the requester is based. Free text from the source. | the source left it empty |
| `status` | `string` | The ticket's state, as one of exactly four **canonical codes**: `open`, `in_progress`, `resolved`, `cancelled`. Your source's own vocabulary is translated into these by `status_map`, so SQL written against this column is portable across sources. These four codes are part of the contract. | never |
| `reopened` | `boolean` | Whether the ticket was reopened after being resolved. **As trustworthy as the source that delivered it** — see the note below. | never |

> **On `reopened`, and the metrics built on it.** This column cannot be null, so
> a source that does not record reopening at all has no honest value to deliver
> and tends to arrive as `false` for every row. That makes `reopen_rate_pct` in
> `mart_cycle_kpi` read **0.0%**, which is "nobody reopens tickets" and not "we
> do not track it" — two different facts the column cannot tell apart. Before
> writing SQL against it, or quoting the rate, find out whether your source
> actually tracks reopening. Nothing about the column's shape changes; what you
> are reading is what it means.

### First response

| Column | Type | Meaning | Null when |
|---|---|---|---|
| `first_response_minutes` | `int` | Minutes from opening to the first human response, as reported by the source. | the source does not record a first response for this ticket |
| `first_response_hours` | `double` | The same measure in hours, rounded to two decimals. | same as above |
| `first_response_sla_hours` | `int` | The first-response target that applies to this ticket, in **calendar hours** (ADR 0005), resolved from `sla_policy.first_response`. Never null when that block is configured, because the policy requires an explicit fallback. | `sla_policy.first_response` is not configured |
| `within_first_response_sla` | `boolean` | Whether the first response met its target. **Its universe is "a first response was recorded"**, not "the ticket is resolved" — first contact happens while the ticket is still open, so this is populated for open tickets too. A ticket with no recorded first response is null here, never `false`: missing data is not a breach. | no first response was recorded, or `sla_policy.first_response` is not configured |

### Resolution

| Column | Type | Meaning | Null when |
|---|---|---|---|
| `resolution_minutes` | `int` | Minutes from opening to resolution, as reported by the source. | the ticket is not resolved |
| `resolution_hours` | `double` | The same measure in hours, rounded to two decimals. | the ticket is not resolved |
| `sla_hours` | `int` | The resolution target that applies to this ticket, in **calendar hours** (ADR 0005), resolved from `sla_policy.resolution`. Never null: the policy requires an explicit fallback. | never |
| `within_sla` | `boolean` | Whether the ticket was resolved within `sla_hours`. Its universe is resolved tickets only: an open ticket has not breached its resolution target yet, and a cancelled one never will. For open tickets, use `breached_backlog`. | the ticket is not resolved |

### Backlog

Both measured against `reference_date`, not against wall-clock time.

| Column | Type | Meaning | Null when |
|---|---|---|---|
| `age_hours` | `double` | How long the ticket has been open as of `reference_date`, in hours, rounded to two decimals. | the ticket is not open (`status` is `resolved` or `cancelled`) |
| `breached_backlog` | `boolean` | Whether an **open** ticket has already blown past `sla_hours` without being resolved. `false` — not null — for tickets that are not open, so that `SUM`/`COUNT` over the column needs no guard. | never |

### Satisfaction

| Column | Type | Meaning | Null when |
|---|---|---|---|
| `satisfaction_score` | `int` | The requester's rating. The accepted range is configurable (`quality.satisfaction`) and enforced by the quality gate; the default is 1–5. | the requester did not rate the ticket |

## Core marts

These marts are built by the core on every run, and **their names are part of
the contract**:

- `mart_cycle_kpi` — one row per cycle, with the headline indicators
- `mart_technician_productivity` — one row per technician per cycle, ranked
- `mart_category_sla` — one row per category per cycle
- `mart_daily_volume` — one row per day, with a 7-day moving average

**Their columns are not part of the contract.** Mart columns track whatever the
example dashboard needs and will change. If you depend on a specific number,
derive it from `fact_tickets`. That is what the fact is for — and `marts.extra`
in your configuration is how you materialize that derivation as a mart of your
own, named by you and built in the same gold write as the core catalog. Your SQL
can read `fact_tickets`, the core marts, and any extra mart declared before it.

## What is guaranteed, and what is not

Guaranteed, and changeable only in a major version:

- the **names and types** of the columns listed above
- their **meaning and null semantics**, as described above
- the four canonical `status` codes
- the names of the core marts
- the grain: one row per ticket, current state as of `reference_date`
- that these names stay queryable from the SQL of an extra mart (`marts.extra`)

Explicitly **not** guaranteed:

- **Column order.** Select by name. `SELECT *` into a positional consumer will
  break, and that is not a contract violation. New columns are added freely.
- **The columns of the core marts** (their names are; their contents are not).
- **The bronze and silver layers.** Their shape, their partitioning, and these
  internal columns in particular: `_ingested_at`, `_source`, `_source_file`,
  `cycle_year`, `cycle_month`, `export_date`, `requester_id`. They exist to make
  the pipeline work, not to be queried.
- **Physical layout**: file format (Delta or Parquet), partitioning, file sizes,
  table paths.
- **Row counts for a given input.** The quality gate may stop the pipeline
  entirely rather than publish data it judges broken (ADR 0001).
- **Anything not named on this page.**

## Changing this contract

Renaming a column of `fact_tickets`, changing its type, or removing it is a
**major version change**. There is no deprecation path short of that: adopters
have SQL in production, and a silent rename gives them a wrong number in a
report rather than an error.

Adding a column is a minor version change, and safe — which is why column order
is not promised.

`tests/test_public_contract.py` fails on any such change. That failure is not a
bug to route around: it is the question *"is this a major version change?"*
being asked at the right moment. If the answer is yes, change
`FACT_TICKETS_SCHEMA` in `servicedesk_pipeline/contract.py`, update this page,
and bump the major version.
