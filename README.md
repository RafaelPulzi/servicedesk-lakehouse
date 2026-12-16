<div align="center">

# 🛠️ Service Desk Lakehouse

**A medallion lakehouse that turns Service Desk tickets into a management report. Write one adapter, write one config file, never touch the core.**

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-4.0-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-lakehouse-00ADD8)
![AWS S3](https://img.shields.io/badge/AWS%20S3-storage-569A31?logo=amazons3&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-job-FF3621?logo=databricks&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-serving-4169E1?logo=postgresql&logoColor=white)
![pytest](https://img.shields.io/badge/pytest-255%20tests-0A9EDC?logo=pytest&logoColor=white)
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

No cloud account, no Docker, no credentials. A built-in simulator generates
realistic exports so you can see the whole thing run:

```bash
pip install -r requirements.txt && pip install -e .
python -m servicedesk_pipeline.run_pipeline --steps source bronze silver quality gold
```

That writes Parquet under `./lakehouse/`. Add the dashboard:

```bash
streamlit run dashboard/app.py          # http://localhost:8501
```

---

## Adopting it: write your adapter → configure → run

This is the whole path. There are three steps and the third one is `run`.

### 1. Write your adapter

**This is the only code you write.** A source adapter is the single integration
boundary of the project ([ADR 0004](docs/adr/0004-capacidade-do-adaptador-de-origem.md)):
the core — cleaning, quality gate, fact, marts — imports no adapter and does not
know whether your data came from a CSV, a Jira API or a ServiceNow table.

Start from an existing one:

- [`adapters/reference.py`](src/servicedesk_pipeline/adapters/reference.py) — the
  reference adapter, 70 lines. Read this one first.
- [`adapters/csv_files.py`](src/servicedesk_pipeline/adapters/csv_files.py) — a
  directory of CSVs, the common case for exporting by hand. If your source is
  files, you may not need to write anything at all.

An adapter does two things:

```python
class MyAdapter(SourceAdapter):
    capability = CAPABILITY_FULL_EXPORT      # or CAPABILITY_INCREMENTAL

    def prepare(self, settings):             # optional
        """Materialize the load, if your source needs it. An API does not."""

    def fetch_exports(self, spark, settings):
        """Yield one Export per batch of tickets, each with a reference date."""
```

`capability` is **declared by the adapter, not configured**, because it is a
property of your source rather than a preference. Features require capabilities:
edition rebuild requires `full_export`, and is refused — with an explanation —
over an `incremental` source.

The input contract (16 fields, with types and meanings) is documented in
`REQUIRED_FIELDS` in [`adapters/base.py`](src/servicedesk_pipeline/adapters/base.py).
Your adapter may deliver everything as text; converting is the silver layer's job.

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

### The quality gate stops the pipeline

It runs before the silver layer is persisted and, on failure, **publishes
nothing** ([ADR 0001](docs/adr/0001-gate-de-qualidade-que-para.md)). Key
uniqueness, status and priority domains, lifecycle coherence, satisfaction
range. Each check's severity is configurable — except the structural invariants,
which cannot be downgraded, because a report built on duplicated keys is not a
degraded report, it is a wrong one.

### Rebuilding a past edition

Because bronze preserves every export, the report for a past cycle can be
rebuilt **as it was published then** — backlog measured against that month's
reference date, not today's:

```bash
python -m servicedesk_pipeline.run_pipeline --rebuild-cycle 2026-01
```

It writes to gold under names suffixed by the cycle, leaving the current view
untouched. It requires a `full_export` source, and says why when it refuses.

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
dashboard/               # Streamlit example (see above)
sql/gold_models.sql      # documented analytical SQL, mirrors transform_gold
tests/                   # 255 tests (pytest)
docs/contracts/          # ⭐ the fact_tickets public contract — read before SQL
docs/adr/                # architecture decision records
GLOSSARY.md              # canonical domain vocabulary
```

## Stack

Python 3.11 · PySpark 4.0 · Delta Lake 4.0 · pydantic 2 · PostgreSQL ·
Streamlit · pytest · GitHub Actions · AWS S3 · Databricks

> **About the data:** the real source (corporate tickets) is under NDA and cannot
> be published. The project ships a **simulator** that recreates the structure
> and the typical imperfections of that data — duplicates, inconsistent casing,
> negative durations, blank satisfaction — without exposing anything from a
> client. It is also the reference adapter's engine, which is why `status_map`
> is not a trivial identity mapping.

## License

MIT.
