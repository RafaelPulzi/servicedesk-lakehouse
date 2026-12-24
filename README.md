<div align="center">

# 🛠️ Service Desk Lakehouse

**A medallion lakehouse that turns Service Desk tickets into a management report. Write one adapter, write one config file, never touch the core.**

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-4.0-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-lakehouse-00ADD8)
![AWS S3](https://img.shields.io/badge/AWS%20S3-storage-569A31?logo=amazons3&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-job-FF3621?logo=databricks&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-serving-4169E1?logo=postgresql&logoColor=white)
![pytest](https://img.shields.io/badge/pytest-329%20tests-0A9EDC?logo=pytest&logoColor=white)
![CI](https://img.shields.io/badge/GitHub%20Actions-CI-2088FF?logo=githubactions&logoColor=white)

</div>

---

Most Service Desk management reports are assembled **by hand**: someone exports
from one or more systems, pastes into a spreadsheet, cross-references category
with SLA and technician, checks, formats. Four hours, every cycle, redone from
scratch, impossible to audit — and the spreadsheet breaks silently when the data
arrives dirty.

This project replaces that with a pipeline: ingest raw, clean, model, publish.
It is built to be **adopted**, not just read. Your source system is not
anticipated here, and it does not need to be.

## Before you invest any time

Two things decide whether this project fits your case. Both are deliberate, both
are documented, and you should know them now rather than after a day of work.

> ### ⏱️ All SLA is counted in **calendar hours**, not business hours
>
> A ticket opened Friday at 5pm with a 4-hour target is breached by Friday at
> 9pm, even if nobody works weekends ([ADR 0005](docs/adr/0005-sla-em-horas-corridas.md)).
>
> **If you compare these numbers against a report calculated in business hours,
> they will not match.** That is not a defect — it is the project's single
> biggest simplification. Business-hour SLA needs a calendar of holidays,
> shifts and timezones per site, and that is a project of its own.
>
> If your operation measures SLA in business hours, read this as: the structure
> here is useful to you, the SLA numbers are not, and you will need to replace
> the SLA computation. Everything else works.

> ### 📦 Version 2.x does not read artifacts written by 1.x
>
> The 2.0.0 release renamed the whole silver and gold data model from Portuguese
> to English in order to publish `fact_tickets` as a stable public contract. A
> 1.x lakehouse is not readable by 2.x, and there is no migration.
>
> **The supported path is to recreate the local lakehouse from your source.**
> Point the adapter at your exports and run the pipeline; bronze is rebuilt by
> re-ingesting, and silver and gold are derived.
>
> This is worth reconciling with [ADR 0002](docs/adr/0002-bronze-append-only-de-exports-completos.md),
> which makes bronze append-only precisely so the history of what arrived is
> auditable and reprocessable.
> **That auditability holds within a major version.**
> Across a major version, the guarantee is that the *source* exports
> remain the system of record — not that the bronze tables survive a rename of
> the model built on top of them. Breaking it once was the price of having a
> contract at all; from 2.0.0 on, renaming a column of `fact_tickets` is itself
> a major version change ([ADR 0006](docs/adr/0006-fato-como-contrato-publico.md)).

---

## Try it in two commands

### Prerequisites

- **Java 17.** PySpark runs on the JVM. `java -version` should print 17.
- **Python 3.10 to 3.13.** PySpark 4.0 does not support 3.14, and `pip`
  will not stop you from trying — see the note below.
- **Linux or macOS. On Windows, use WSL** (`wsl --install`).

> **Why WSL and not Windows directly:** the pipeline cannot write a single
> table natively on Windows. Spark needs Hadoop's native binaries — it looks
> for `winutils.exe` via `HADOOP_HOME` — and the run dies at the bronze write
> with `HADOOP_HOME and hadoop.home.dir are unset`. There is no community build
> of those binaries for the Hadoop 3.4.1 that PySpark 4.0 bundles, and this
> project will not point you at an unofficial one. Inside WSL everything below
> works unchanged, and that is the supported path.

A built-in simulator generates realistic exports so you can see the whole thing
run:

```bash
pip install -r requirements.txt && pip install -e .
python -m servicedesk_pipeline.run_pipeline --steps source bronze silver quality gold
```

That writes **Delta tables under `./data/lakehouse/`** — bronze, silver and
gold, plus the raw exports the simulator produced. Two things to expect on a
first run, neither of them obvious:

- **`pip install` downloads about 440 MB.** PySpark 4.0 publishes no wheel, only
  a source distribution, so this is a one-off but it is not quick on a home
  connection. Measured at 48–57 seconds on a GitHub runner with a cold cache;
  budget more than that for yourself.
- **The first pipeline run fetches the Delta JARs from Maven**, so it needs
  network. Delta is the default because it is the production format; `parquet`
  is the offline fallback (`storage.table_format`), and it is what CI uses.

The defaults simulate **20,000 tickets over 6 monthly exports**, which lands
around 71,000 raw records — the same ticket reappearing in later exports, by
design ([ADR 0002](docs/adr/0002-bronze-append-only-de-exports-completos.md)).
The whole thing takes about two and a half minutes from an empty folder.

Add the dashboard:

```bash
streamlit run dashboard/app.py          # http://localhost:8501
```

---

## What is verified, and what is not

If you evaluate data projects you already have the sceptical question: *has this
ever run on real data?* Here is the honest answer, because you would find it out
anyway and finding it out later is worse.

**The source this was built against cannot be published.** It is a real Service
Desk operation under NDA, which is why the repository ships a simulator instead
of a sample dump. The simulator is not a happy path: it reproduces the defects
that make this kind of data annoying — the same ticket reappearing across
exports with a different state, missing closure timestamps, satisfaction scores
that are absent more often than present.

**Verified:**

- **329 tests** on every push, in a hermetic CI that writes Parquet and reaches
  no network and no database.
- The pipeline end to end over simulated exports — source through bronze,
  silver, the quality gate, gold and the marts — plus the dashboard serving.
- **Two independent adapters against the same input contract**: the reference
  one and [`csv_files`](src/servicedesk_pipeline/adapters/csv_files.py). The
  second exists precisely to prove the boundary is a boundary; if writing it had
  required touching the core, the protocol would have been wrong.
- The walk from an empty folder to a serving lakehouse, **measured** rather than
  assumed: about two and a half minutes, on Linux.
- A **third adapter, for GLPI-shaped exports**, running end to end on every
  push over files the simulator did not produce
  ([`examples/glpi/`](examples/glpi/)).

**Not verified:**

- **No export from a real commercial tool has ever passed through here.** No
  Jira, no ServiceNow, no GLPI instance. The worked example reproduces a GLPI
  export's *shape* faithfully, and its data is generated — enough to prove the
  path works and to show where the decisions live, not enough to call the
  integration proven against a live installation.
- **No production run.** Nobody, the author included, operates this against a
  live Service Desk.
- **The WSL path is documented but not exercised first-hand.** The Windows
  posture above is derived from the failure this project hits on Windows and
  from what PySpark bundles, not from a verified WSL run.

**How you close that gap for your own source, without trusting us:** inherit
[`adapters/contract_kit.py`](src/servicedesk_pipeline/adapters/contract_kit.py)
in your own test suite, point it at your adapter, and your CI tells you whether
your source meets the contract — field by field, type by type, including that
the reference date is constant within an export. The gap is not closed by a
promise from this project. It is closed by you, with a tool this project ships.

---

## Adopting it: write your adapter → configure → run

This is the whole path. There are three steps and the third one is `run`.

### Before you write anything: does your source export CSV?

If somebody in your operation can click "export" and get a CSV, you may not need
to write Python at all. The [`csv_files`](src/servicedesk_pipeline/adapters/csv_files.py)
adapter is already written, already tested, and reads a directory of exports —
one file per cycle, named so they sort chronologically.

What it needs is a CSV that already carries the contract's 16 field names. No
commercial tool exports them, so here is the whole path from a real export —
spreadsheet work and configuration, no code:

1. **Rename your columns** to the contract's names, in your export template or
   in a spreadsheet. A typical helpdesk export covers 12 of the 16.
2. **Add `export_date`** as a constant column: the date that export was taken.
   No tool exports its own reference date, and the pipeline needs it to know
   which cycle the file describes.
3. **Add the fields your tool does not export, empty.** `technician_id` and
   `first_response_minutes` are both allowed to be null — an empty column is a
   valid answer, it just costs you the metrics built on them.
4. **Decide what to do about `reopened`** — read the warning below first.
5. **Configure** `status_map` and the SLA policy with your own vocabulary
   (`Resolvido`, `Alta`), so the quality gate accepts your values. That is YAML,
   not code — see [step 3](#3-configure).

> ⚠️ **`reopened` has no honest empty value.** The contract does not allow it to
> be null, so the tempting move is to fill it `false` for every row. Do not do
> that without knowing the cost: `reopen_rate_pct`, published in
> `mart_cycle_kpi` and read by whoever gets the report, becomes a confident
> **0.0%** — which reads as "nobody reopens tickets", not as "we do not track
> it". No quality check catches it, because `false` is a perfectly valid
> boolean. If your tool keeps reopening in the ticket's history rather than in a
> column, deriving that field is precisely the reason to write an adapter.

Everything else about your source — an API, a database, pagination, joining two
tables — is the next section.

### See one first: a GLPI export, end to end

Before writing anything, read the one that already exists.
[`examples/glpi/`](examples/glpi/) is a worked example over three monthly GLPI
exports — real column names, Portuguese status vocabulary, duration stamped on
cancelled tickets. It is a **hypothetical operation**, generated data and
invented technicians, but the shape is how a GLPI export actually arrives.

```bash
python -m servicedesk_pipeline.run_pipeline \
    --config examples/glpi/settings.yaml \
    --steps source bronze silver quality gold
```

Under twenty seconds, no network, no database. **It runs on every push to this
repository**, so the walkthrough's numbers are read from a real run rather than
estimated — and it is the only thing here that proves, in execution, that an
adopter's adapter crosses the whole pipeline.

What it shows that prose cannot: the twelve renames are mechanical, and the
**four derivations are the job** — `export_date` from the file name, `reopened`
from a count, `first_response_minutes` from a timestamp difference,
`technician_id` from the technician's name, each with its honest caveat. It also
declares a model divergence (GLPI stamps a resolution time on cancelled tickets)
and you can watch the quality gate report it.

→ **[Read the walkthrough](examples/glpi/README.md)**

### 1. Write your adapter

**This is the only code you write.** A source adapter is the single integration
boundary of the project ([ADR 0004](docs/adr/0004-capacidade-do-adaptador-de-origem.md)):
the core — cleaning, quality gate, fact, marts — imports no adapter and does not
know whether your data came from a CSV, a Jira API or a ServiceNow table.

Start from an existing one:

- [`adapters/reference.py`](src/servicedesk_pipeline/adapters/reference.py) — the
  reference adapter, ~80 lines of code. Read this one first.
- [`adapters/csv_files.py`](src/servicedesk_pipeline/adapters/csv_files.py) — a
  directory of CSVs, the common case for exporting by hand. Read it if your
  source is files but the no-code path above does not fit.

One method is required. The other two are optional:

```python
class MyAdapter(SourceAdapter):
    capability = CAPABILITY_FULL_EXPORT      # or CAPABILITY_INCREMENTAL

    def validate_options(self, settings):    # optional
        """Reject bad `source.options` — the core asks you, it does not read them."""

    def prepare(self, settings):             # optional
        """Materialize the load, if your source needs it. An API does not."""

    def fetch_exports(self, spark, settings):
        """Yield one Export per batch of tickets, each with a reference date."""
```

`capability` is **declared by the adapter, not configured**, because it is a
property of your source rather than a preference. Features require capabilities:
edition rebuild requires `full_export`, and is refused — with an explanation —
over an `incremental` source.

Everything your adapter needs to be told lives in `source.options`, and that is
the only place. The core passes the map through without interpreting it, so
`directory`, `delimiter` or `page_size` mean whatever you decide — and because
only you know that, only you can reject what is wrong. `validate_options` is
where you do it, and the core calls it **before the Spark session starts**, so a
typo in your configuration costs a second instead of several minutes.

The input contract (16 fields, with types and meanings) is documented in
`REQUIRED_FIELDS` in [`adapters/base.py`](src/servicedesk_pipeline/adapters/base.py).
Your adapter may deliver everything as text; converting is the silver layer's job.

The core checks that contract on every export, before writing anything, so a
delivery that misses a field fails in a second with the missing names listed.
Expect to **derive** some of them: a real tool export rarely carries all 16. The
export's own reference date is not usually a column, and whether a ticket was
ever reopened, or how long the first response took, tend to live in the
ticket's history rather than in a field. That derivation is what an adapter is
for, and it is why renaming columns is not enough
([ADR 0004](docs/adr/0004-capacidade-do-adaptador-de-origem.md)).

### 2. Validate your adapter in your own CI

Inherit the contract test suite from
[`adapters/contract_kit.py`](src/servicedesk_pipeline/adapters/contract_kit.py).
It ships in the installed package, so you do not need this repository:

```python
from servicedesk_pipeline.adapters.contract_kit import SourceAdapterContract

class TestMyAdapter(SourceAdapterContract):
    @pytest.fixture
    def adapter(self):
        return MyAdapter()

    @pytest.fixture
    def adapter_settings(self, my_test_settings):
        return my_test_settings
```

Two fixtures and nothing else. It checks that every export carries the required
fields, that the values convert to the contract's types, that the reference date
is present and identical across each export, that **your declared capability
matches what you actually deliver**, and that reading twice gives the same
result.

That capability check is the one worth having: an adapter that claims
`full_export` and delivers partial batches breaks nothing immediately — it
produces a wrong rebuilt edition months later, and nobody connects the two.

### 3. Configure

One file: [`config/settings.yaml`](config/settings.yaml). Point it at your
adapter and declare the vocabulary of your source.

```yaml
source:
  adapter: my_company.jira:MyAdapter   # or: csv_files
  options:
    directory: ./data/exports          # whatever your adapter needs

status_map:                            # your source's words → canonical codes
  Aberto: open
  "Em Andamento": in_progress
  Resolvido: resolved
  Cancelado: cancelled

sla_policy:
  key: priority                        # or priority+category, priority+site
  resolution:
    default_hours: 72                  # mandatory fallback: never null
    rules:
      - { priority: Crítica, hours: 4 }
      - { priority: Alta, hours: 8 }

cycle:
  anchor: opened                       # or closed
```

Everything that varies between operations lives here: the status vocabulary of
your source, the SLA policy and its composite key, which timestamp anchors a
monthly cycle, how severe each quality check is, and any extra marts you want.

Bad configuration fails **before the Spark session starts**, naming the exact
key and the accepted values.

### 4. Run

```bash
python -m servicedesk_pipeline.run_pipeline
```

Steps: `source → bronze → silver → quality → gold → postgres`. Pass `--steps` to
run a subset, `--no-postgres` to skip the serving load, and
`--rebuild-cycle YYYY-MM` to republish a past cycle's edition as it stood then.

---

## What happens when you run it

Step by step, in order, with **where it stops** — because knowing where a
pipeline refuses to continue is more useful than knowing where it succeeds.

### Before Spark starts

**1. Configuration is read and validated.** `config/settings.yaml`, then
environment variables on top of it (`STORAGE_BACKEND`, `TABLE_FORMAT`,
`CYCLE_ANCHOR`, `PG_*`…). Validation runs on the **effective** values, so an
override from your scheduler is checked too.

> ⛔ **Stops here** if a key is unknown, missing, of the wrong type, or outside
> the accepted values — and reports *every* problem at once, naming each key.
> This happens before the Spark session exists, so a typo costs a second
> instead of several minutes.

**2. The adapter is resolved** from `source.adapter`, its import is verified, and
it is asked to check its own `source.options`. The core never reads those
options — it asks the adapter that owns them.

> ⛔ **Stops here** if the adapter cannot be imported, is not a `SourceAdapter`,
> or rejects its options. Still no Spark.

**3. `source` step — the adapter materializes its load.** `adapter.prepare()`.
The reference adapter simulates tickets and writes raw files; the CSV adapter
only checks the directory exists; an API adapter does nothing. Still no Spark.

**4. The Spark session starts.** Local or cluster, Delta or Parquet, according
to configuration.

### Bronze — what arrived, preserved

**5. `bronze` step — each export is appended.** The adapter yields one `Export`
per batch; each gets `_ingested_at`, `_source` and `_source_file` and is
**appended**, never overwritten ([ADR 0002](docs/adr/0002-bronze-append-only-de-exports-completos.md)).
Bronze accumulates the history of exports, so every version of every ticket
survives — that is what makes rebuilding a past edition possible at all.

Values stay exactly as the source wrote them. `Resolvido` is still `Resolvido`
here: translating in bronze would mean a change to `status_map` rewrites history.

> ⛔ **Stops here** if the adapter yields no export at all. Publishing an empty
> gold is worse than failing.

### Silver — one row per ticket, cleaned

**6. `silver` step.** Bronze is read and passed through `clean()`, in this order:

1. **types** — timestamps, integers, and `reopened` as boolean (your adapter may
   deliver everything as text);
2. **text standardization** — category title-cased, priority and status trimmed;
3. **canonical translation** — your source's status words become `open`,
   `in_progress`, `resolved`, `cancelled` via `status_map`. An unmapped value
   **passes through unchanged**, on purpose, so the gate can name it;
4. **impossible durations dropped** — negative resolution times. This happens
   *before* deduplication, so an earlier valid version of the same ticket
   survives in place of a corrupted one;
5. **deduplication** — the latest version of each `ticket_id` wins, by
   `export_date`, with re-ingestion of the same export broken by `_ingested_at`;
6. **derivation** — the cycle and its partitions (honoring `cycle.anchor`),
   hours from minutes, the two SLA targets from your policy, and the two
   adherence flags. `within_sla` covers resolved tickets only;
   `within_first_response_sla` covers tickets that *have* a first response —
   including open ones, because first contact happens while the ticket is open.

**7. The quality gate runs — before the write.** Key uniqueness, status and
priority domains, lifecycle coherence, satisfaction range.

> ⛔ **Stops here** if a `fail`-severity check fails, and this is the one that
> matters most ([ADR 0001](docs/adr/0001-gate-de-qualidade-que-para.md)):
> **nothing is published, and the previous silver stays intact.** The pipeline
> refuses to replace a correct report with a wrong one. Severities are
> configurable, except the structural invariants — a report built on duplicated
> keys is not a degraded report, it is a wrong one.

**8. Silver is written**, partitioned by cycle, overwriting the previous state.
It is derived data: the history lives in bronze.

**9. `quality` step** re-reads the *persisted* silver and runs the checks again.
The gate that protects the pipeline is the one in step 7; this step exists to
audit the published table, or to run the checks on their own.

### Gold — the report

**10. `gold` step.** Silver is read and the models are built in order:

1. **`fact_tickets`** — one row per ticket. `reference_date` is set to the
   latest `export_date` present in the data, and **every backlog measure is
   taken against it**, not against the clock of whoever runs the pipeline. Rerun
   the pipeline on the same data and you get the same numbers.
2. **the core marts**, each registered as a queryable view;
3. **your extra marts** from `marts.extra`, in declared order, each also
   registered — so a later one can build on an earlier one.

> ⛔ **Stops here** if the SQL of one of *your* marts fails, with a message that
> starts with the name of your mart and lists what is queryable — not a Spark
> stack trace you have to trace back yourself.

Each model is written to gold, overwriting.

**11. `postgres` step** creates the schema if needed and loads the served
tables. Skipped entirely when `serving.postgres.enabled` is false, or with
`--no-postgres`.

**12. The dashboard** reads from Postgres and falls back to reading the gold
files directly if the database is unavailable — so it comes up either way.

### The other path: rebuilding a past edition

`--rebuild-cycle 2026-01` runs instead of all of the above:

**1.** The adapter's capability is checked **before bronze is even read**.

> ⛔ **Stops here** if the source is `incremental`, explaining why: over a source
> that delivers only what changed, the absence of a ticket in a batch does not
> mean it did not exist. The cut would produce a plausible, wrong edition that
> nobody would notice.

**2.** Bronze is read and **cut** at the export of the target cycle: everything
with `export_date` later than it is discarded.

**3.** The same `clean()` and the same gate and the same `build_gold()` run over
the cut — no business rule is duplicated. Deduplication now picks the latest
version *within that universe*, and `reference_date` naturally lands on that
cycle's export, so backlog is measured against the clock of the time.

**4.** The result is written to gold under names suffixed by the cycle
(`fact_tickets_2026-01`). The current view and Postgres are not touched.

---

## What you get

A gold layer organized **by cycle** (the month a ticket is attributed to):

| Mart | One row per | Highlights |
|---|---|---|
| `mart_cycle_kpi` | cycle | backlog, **breached backlog**, SLA adherence, first-response adherence, satisfaction, reopen rate |
| `mart_technician_productivity` | technician × cycle | volume and SLA rank within the cycle |
| `mart_category_sla` | category × cycle | adherence and share of cycle volume |
| `mart_daily_volume` | day | 7-day moving average |

Plus **`fact_tickets`**, one row per ticket at its current state — the table you
write SQL against.

**Breached backlog** is the metric most worth knowing about: tickets still open
whose age has already passed their SLA target, measured against the reference
date of the latest export rather than against the clock of whoever runs the
pipeline. It is where to act first, and it does not exist in a spreadsheet
report.

### `fact_tickets` is a public contract

Its column names, types, meanings and null semantics are documented in
[`docs/contracts/fact-tickets.md`](docs/contracts/fact-tickets.md) and will not
change without a major version bump. The document also says explicitly what is
**not** guaranteed — column order, the columns of the core marts, the bronze and
silver layers — because without that, you end up depending on anything you can
see.

A schema test fails if a column of the fact is renamed, retyped or removed. That
failure is the question *"is this a major version change?"* being asked at the
right moment.

Need a metric the core does not ship? Declare your own mart in SQL:

```yaml
marts:
  extra:
    - name: mart_sla_by_site
      sql: |
        SELECT cycle, site, COUNT(*) AS total_tickets
        FROM fact_tickets
        GROUP BY cycle, site
```

It runs after the core catalog, in the same gold write. The core marts
themselves are **not replaceable** by configuration — the opinion about which
metrics matter is what the project has to offer.

---

## Architecture

```
 SOURCE          ──  source adapter: the ONLY integration boundary. Declares a
   │                 capability (full_export | incremental) and yields exports
   │                 in the input contract. The core knows no source at all.
   │  export-by-export ingestion + provenance metadata
   ▼
 BRONZE          ──  append-only: accumulates the history of exports (every
   │                 version of every ticket — auditable, reprocessable)
   │  cleaning, typing, latest version per ticket_id, SLA policy
   │  ⛔ quality gate BEFORE the write (failed → nothing is published)
   ▼
 SILVER          ──  one row per ticket (current state), partitioned by cycle
   │  Spark SQL: CTEs + window functions (RANK per cycle, 7-day moving average)
   ▼
 GOLD            ──  fact_tickets + marts per cycle, plus your extra marts
   │  serving load (marts + fact for drill-down)
   ▼
 PostgreSQL  ──▶  Dashboard (example)
```

The same codebase runs in three places, changing only configuration: **local
Parquet** (development and CI, no cloud dependency), **local Delta + Postgres**
via Docker, and **AWS S3 + Databricks** in production — see
[`notebooks/databricks_job.py`](notebooks/databricks_job.py).

The two properties worth restating, both walked through in
[What happens when you run it](#what-happens-when-you-run-it):

- **The quality gate stops the pipeline** instead of quarantining bad rows
  ([ADR 0001](docs/adr/0001-gate-de-qualidade-que-para.md)). It runs before the
  silver write, so a failure leaves the previous report intact.
- **A past cycle's edition can be rebuilt as it was published then**, because
  bronze preserves every export — backlog measured against that month's
  reference date, not today's.

### Decisions and vocabulary

Business rules have a canonical vocabulary in [`GLOSSARY.md`](GLOSSARY.md)
(cycle, breached backlog, "within SLA"…) and architecture decisions are recorded
in [`docs/adr/`](docs/adr/) — why the gate stops instead of quarantining, why
bronze is an append-only log of complete exports, why the adapter declares its
capability. These documents are in Portuguese by design; code, configuration and
the public contract are in English.

---

## The dashboard is an example, not a product

[`dashboard/app.py`](dashboard/app.py) exists to demonstrate that the public
contract is enough to build a serving layer on — it reads only `fact_tickets`
and the core marts. **There is no stability promise over it.** Layout, charts
and cuts will diverge from your operation's taste, and they should. Replace it.

All of its interface text lives in
[`dashboard/locale_pt_br.py`](dashboard/locale_pt_br.py), so adopting it in
another language is replacing one file.

---

## Project structure

```
src/servicedesk_pipeline/
├── config.py            # settings.yaml + env overrides
├── settings_schema.py   # fail-fast config validation (before Spark starts)
├── domain.py            # canonical status codes + source value map
├── cycles.py            # sole owner of the Cycle concept and its anchor
├── sla.py               # SLA policy (composite key, calendar hours — ADR 0005)
├── contract.py          # ⭐ the public contract, declared in code (ADR 0006)
├── marts.py             # your extra marts (extension, not replacement)
├── adapters/            # ⭐ the source boundary — this is where you come in
│   ├── base.py          #    contract, capability, resolution by configuration
│   ├── reference.py     #    reference adapter (read this to write yours)
│   ├── csv_files.py     #    CSV on disk — the second adapter
│   └── contract_kit.py  #    ⭐ pytest suite YOUR adapter inherits to validate
├── generate_data.py     # engine of the reference adapter: simulates a lifecycle
├── ingest_bronze.py     # adapter exports -> bronze (append-only)
├── transform_silver.py  # bronze -> silver + quality gate before the write
├── transform_gold.py    # silver -> gold (Spark SQL: fact + marts)
├── quality_checks.py    # the gate (ADR 0001)
├── reconstruct.py       # rebuild a past cycle's edition
├── load_postgres.py     # gold -> PostgreSQL (serving)
└── run_pipeline.py      # orchestrator (CLI)
examples/glpi/           # ⭐ worked example: a GLPI adapter, run by CI
dashboard/               # Streamlit example (see above)
sql/gold_models.sql      # documented analytical SQL, mirrors transform_gold
tests/                   # 329 tests (pytest)
docs/contracts/          # ⭐ the fact_tickets public contract — read before SQL
docs/adr/                # architecture decision records
GLOSSARY.md              # canonical domain vocabulary
```

## Stack

Python 3.10–3.13 · PySpark 4.0 · Delta Lake 4.0 · pydantic 2 · PostgreSQL ·
Streamlit · pytest · GitHub Actions · AWS S3 · Databricks

> **About the data:** the real source (corporate tickets) is under NDA and cannot
> be published. The project ships a **simulator** that recreates the structure
> and the typical imperfections of that data — duplicates, inconsistent casing,
> negative durations, blank satisfaction — without exposing anything from a
> client. It is also the reference adapter's engine, which is why `status_map`
> is not a trivial identity mapping.

## License

MIT.
