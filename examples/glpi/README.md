# Worked example: a GLPI export, end to end

This is the answer to *"what exactly do I have to write?"*, as code that runs.
It is not a sketch: **this example executes on every push to the repository**,
over exports that did not come from the simulator, and the numbers below were
read from that run — not estimated.

Everything here is a **hypothetical operation**. The tickets are generated, the
technicians are invented, and no real company's data is in this folder. What is
real is the *shape*: the column names, the Portuguese status vocabulary, the
"Resolvido" vs "Fechado" distinction, the duration stamped on cancelled tickets
— all of it the way a GLPI export actually arrives.

## The operation being modelled

A service desk with four locations (head office, two branches, home office),
five technicians, and somebody who exports all tickets to CSV at the end of each
month. Three monthly exports, January to March 2026.

Each export carries **the whole base at that date**, not just the month's
tickets — which is why a ticket opened in January appears again in February with
a different status. That is `full_export`, and it is what makes edition rebuild
possible ([ADR 0002](../../docs/adr/0002-bronze-append-only-de-exports-completos.md)).

## Run it

```bash
python -m servicedesk_pipeline.run_pipeline \
    --config examples/glpi/settings.yaml \
    --steps source bronze silver quality gold
```

No network, no database, no credentials: the example writes Parquet to
`./data/glpi-exemplo/`, and finishes in **under 20 seconds** (16.6s and 19.6s
on the two CI runs measured so far).

## What you have to write, and what you do not

| | file | why |
|---|---|---|
| **write** | [`adapter.py`](adapter.py) | ~90 lines of code. The only code. |
| **write** | [`settings.yaml`](settings.yaml) | configuration: SLA, status vocabulary, marts |
| don't write | the core | it never learns that GLPI exists |

### The twelve renames are the easy part

`ID → ticket_id`, `Data de abertura → opened_at`, and ten more. Mechanical, and
also mandatory: `Tempo de solução (minutos)` has spaces and parentheses, which
Delta refuses in a column name, so the run dies at the bronze write before
anything else.

### The four derivations are the point

The export has no column for four of the contract's sixteen fields. This is
precisely why declarative column mapping does not replace an adapter
([ADR 0004](../../docs/adr/0004-capacidade-do-adaptador-de-origem.md)):

| field | where it comes from | the honest caveat |
|---|---|---|
| `export_date` | the **file name** (`chamados_2026-03-31.csv`) | no tool exports its own reference date; if you name files differently, that is the function you change |
| `reopened` | `Reaberturas > 0` — GLPI counts, the contract wants a boolean | if your export has no such column, read the warning below |
| `first_response_minutes` | the gap between `Data da primeira resposta` and the opening | null when nobody has answered yet, and **null is the right answer**: the ticket leaves the metric's universe instead of entering it with an invented number |
| `technician_id` | slug of the technician's name | two technicians with the same name become one, and a technician who changes name becomes two. In a real operation you replace this with a lookup against GLPI's user table. It is here to show where the decision lives, not to pretend it is trivial |

> ⚠️ **If your export has no reopening information at all**, do not fill
> `reopened` with `false` to make the contract happy. `reopen_rate_pct` in
> `mart_cycle_kpi` would read a confident **0.0%**, which says "nobody reopens
> tickets" rather than "we do not track it", and no quality check catches it.

### Two things configuration handles, not code

**The vocabulary.** GLPI writes `Novo`, `Em atendimento`, `Resolvido`, `Fechado`,
`Cancelado`. The core knows four canonical codes, and `status_map` translates —
note that `Resolvido` and `Fechado` both map to `resolved`, because the
difference between them is workflow, not reporting.

**A model divergence, declared.** GLPI stamps `Data de solução` on cancelled
tickets; this project treats cancelled as unresolved. Rather than silently
tolerating it, the example sets `cancelled_without_resolution: warn` in
`settings.yaml` — a divergence has to be written down and reviewable
([ADR 0003](../../docs/adr/0003-severidade-no-gate-de-qualidade.md)). You can
see it fire in the output below.

## What actually came out

From the run on GitHub Actions:

```
== pipeline | origem=GlpiCsvAdapter (full_export) backend=local formato=parquet ==
[source:glpi] lendo exports de examples/glpi/exports (padrão chamados_*.csv)
[bronze] +20 linhas (chamados_2026-01-31.csv) -> ./data/glpi-exemplo/bronze/tickets
[bronze] +38 linhas (chamados_2026-02-28.csv) -> ./data/glpi-exemplo/bronze/tickets
[bronze] +60 linhas (chamados_2026-03-31.csv) -> ./data/glpi-exemplo/bronze/tickets
[bronze] carga concluída: 118 linhas anexadas em 3 export(s)
[quality] OK     silver_not_empty (fail): 60 linhas
[quality] OK     ticket_id_unique (fail): 60 ids distintos de 60 linhas
[quality] OK     ticket_id_not_null (fail): 0 nulos
[quality] OK     no_negative_duration (fail): 0 negativos
[quality] OK     priority_domain (fail): ok
[quality] OK     status_domain (fail): ok
[quality] OK     export_date_present (fail): 0 sem export_date
[quality] OK     open_without_closure (fail): 0 abertos com closed_at/duração
[quality] OK     resolved_with_closure (fail): 0 resolvidos sem closed_at/duração
[quality] AVISO  cancelled_without_resolution (warn): 5 cancelados incoerentes
[quality] OK     satisfaction_in_range (fail): 0 fora de 1..5
[silver] 60 linhas limpas -> ./data/glpi-exemplo/silver/tickets
[gold] fact_tickets: 60 linhas
[gold] mart_cycle_kpi: 3 linhas
[gold] mart_technician_productivity: 15 linhas
[gold] mart_category_sla: 18 linhas
[gold] mart_daily_volume: 51 linhas
[gold] mart_sla_por_unidade: 12 linhas
== concluído em 16.6s ==
```

Three numbers worth reading twice:

- **118 raw rows become 60 tickets.** Bronze keeps every version of every
  ticket, as it arrived; silver reduces each `ticket_id` to its latest version.
  The ratio is the point of an append-only bronze, not a deduplication bug.
- **The warning fired, with 5 rows.** The model divergence you declared is
  reported rather than ignored — and the pipeline kept going, because you said
  `warn` and not `fail`. Had you left the default, those five cancelled tickets
  would have stopped the run.
- **`mart_sla_por_unidade` has 12 rows.** That mart does not exist in the core
  catalogue; it is eleven lines of SQL in `settings.yaml`, because an operation
  with branches wants SLA per location. Adding a mart is configuration
  ([ADR 0006](../../docs/adr/0006-fato-como-contrato-publico.md)).

## Where the real data would differ

Being specific about the limits, since the whole example is hypothetical:

- **Volume.** 60 tickets over three months is a small desk. Nothing here
  measures performance.
- **Vocabulary.** GLPI is configurable, so your status and priority names are
  probably not these. That is why they are configuration.
- **Reopening.** The `Reaberturas` column is the cleanest possible case. In many
  installations reopening lives in the ticket's followups and needs a join.
- **Technician identity.** Derived from the name here; in production it comes
  from the user table.

## Verify it against *your* source

The example adapter is tested with the same kit the README asks you to inherit
([`contract_kit.py`](../../src/servicedesk_pipeline/adapters/contract_kit.py)) —
see [`tests/test_exemplo_glpi.py`](../../tests/test_exemplo_glpi.py). If the
example did not pass the project's own kit, the kit would be worthless.

Copy this folder, point the adapter at your exports, and let your CI tell you
whether your source meets the contract.
