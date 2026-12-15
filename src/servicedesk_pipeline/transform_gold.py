"""Camada GOLD — modelo dimensional e marts de consumo (Spark SQL).

Esta é a camada que substitui o relatório gerencial montado à mão: em vez de
alguém cruzar planilhas por ~4h, as marts abaixo são recalculadas pelo pipeline
e ficam prontas para o dashboard/BI.

Semântica (ver GLOSSARY.md):
  * **competência** = o ciclo a que o chamado pertence; todas as marts agregam
    por ciclo, como o relatório mensal real. A gold é **consumidora** da coluna
    de competência: quem a define é ``cycles.py``, dono único do conceito — as
    queries abaixo a referenciam pelo nome, nunca a derivam;
  * métricas de SLA/resolução/satisfação contam só chamados **Resolvidos**
    (``within_sla`` já vem nulo para cancelados/abertos desde a silver);
  * **backlog** = chamados ainda abertos; **backlog estourado** = abertos cuja
    idade já passou do SLA, medida contra a data de referência do export mais
    recente (nunca contra o relógio de quem roda o pipeline).

As transformações são escritas em **Spark SQL** de propósito, para evidenciar
SQL analítico: CTEs e window functions (RANK, AVG OVER, média móvel de 7 dias).
As marts consomem a view ``fact_tickets`` (construída primeiro), que já traz
as colunas derivadas de backlog — uma fonte única para as regras.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from .config import Settings
from .io_utils import read_table, write_table

# ---------------------------------------------------------------------------
# Consultas SQL (espelhadas em sql/gold_models.sql para documentação).
# A silver é registrada como `silver_tickets`; o fato, como `fact_tickets`.
# ---------------------------------------------------------------------------

# fact_tickets — grão: 1 linha por chamado (última versão), enriquecida com
# a situação de backlog em relação à data de referência do export mais recente.
SQL_FACT_TICKETS = """
WITH ref AS (
    SELECT MAX(export_date) AS reference_date FROM silver_tickets
)
SELECT
    t.ticket_id,
    t.opened_at,
    t.closed_at,
    t.opened_date,
    t.cycle,
    t.channel,
    t.category,
    t.priority,
    t.technician_id,
    t.technician_name,
    t.site,
    t.status,
    t.reopened,
    t.first_response_minutes,
    t.first_response_hours,
    t.first_response_sla_hours,
    t.within_first_response_sla,
    t.resolution_minutes,
    t.resolution_hours,
    t.sla_hours,
    t.within_sla,
    t.satisfaction_score,
    r.reference_date,
    -- CAST explícito: sem ele o literal 3600.0 torna a expressão decimal(24,2),
    -- um tipo que vazaria o ROUND para o contrato público. As demais colunas de
    -- horas são double, e esta promete o mesmo (docs/contracts/fact-tickets.md).
    CASE WHEN t.status IN ('open', 'in_progress')
         THEN CAST(ROUND((unix_timestamp(r.reference_date) - unix_timestamp(t.opened_at)) / 3600.0, 2) AS double)
    END AS age_hours,
    CASE WHEN t.status IN ('open', 'in_progress')
         THEN (unix_timestamp(r.reference_date) - unix_timestamp(t.opened_at)) / 3600.0 > t.sla_hours
         ELSE false
    END AS breached_backlog
FROM silver_tickets t
CROSS JOIN ref r
"""

# mart_cycle_kpi — o "cabeçalho" do relatório, uma linha por competência.
# AVG(CASE WHEN ... WHEN NOT ... END) preserva nulos: cancelados e abertos não
# entram no denominador do SLA (um ELSE 0 os contaria como "fora do SLA"). O
# mesmo vale para a primeira resposta, cujo universo é outro: chamado sem
# primeiro contato registrado não é descumprimento, é ausência de dado.
SQL_MART_CYCLE_KPI = """
SELECT
    cycle,
    COUNT(*)                                                      AS total_tickets,
    SUM(CASE WHEN status = 'resolved' THEN 1 ELSE 0 END)         AS resolved,
    SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END)         AS cancelled,
    SUM(CASE WHEN status IN ('open', 'in_progress') THEN 1 ELSE 0 END) AS backlog,
    SUM(CASE WHEN breached_backlog THEN 1 ELSE 0 END)            AS breached_backlog,
    ROUND(AVG(CASE WHEN within_sla THEN 1.0 WHEN NOT within_sla THEN 0.0 END) * 100, 1) AS pct_within_sla,
    ROUND(AVG(CASE WHEN within_first_response_sla THEN 1.0 WHEN NOT within_first_response_sla THEN 0.0 END) * 100, 1) AS pct_within_first_response_sla,
    ROUND(AVG(CASE WHEN status = 'resolved' THEN resolution_hours END), 2)             AS avg_resolution_hours,
    ROUND(AVG(CASE WHEN status = 'resolved' THEN CAST(satisfaction_score AS DOUBLE) END), 2) AS avg_satisfaction,
    ROUND(AVG(CASE WHEN status = 'resolved' THEN CASE WHEN reopened THEN 1.0 ELSE 0.0 END END) * 100, 1) AS reopen_rate_pct,
    COUNT(DISTINCT technician_id)                                 AS active_technicians
FROM fact_tickets
GROUP BY cycle
ORDER BY cycle
"""

# mart_technician_productivity — métricas por técnico DENTRO de cada ciclo,
# com ranking por ciclo (window function particionada pela competência).
SQL_MART_TECHNICIAN_PRODUCTIVITY = """
WITH by_technician AS (
    SELECT
        cycle,
        technician_id,
        technician_name,
        COUNT(*)                                              AS total_tickets,
        SUM(CASE WHEN status = 'resolved' THEN 1 ELSE 0 END) AS resolved,
        ROUND(AVG(CASE WHEN status = 'resolved' THEN resolution_hours END), 2) AS avg_resolution_hours,
        ROUND(AVG(CASE WHEN within_sla THEN 1.0 WHEN NOT within_sla THEN 0.0 END) * 100, 1) AS pct_within_sla,
        ROUND(AVG(CASE WHEN status = 'resolved' THEN CAST(satisfaction_score AS DOUBLE) END), 2) AS avg_satisfaction,
        ROUND(AVG(CASE WHEN status = 'resolved' THEN CASE WHEN reopened THEN 1.0 ELSE 0.0 END END) * 100, 1) AS reopen_rate_pct
    FROM fact_tickets
    GROUP BY cycle, technician_id, technician_name
)
SELECT
    *,
    RANK() OVER (PARTITION BY cycle ORDER BY resolved DESC)               AS rank_volume,
    RANK() OVER (PARTITION BY cycle ORDER BY pct_within_sla DESC NULLS LAST) AS rank_sla
FROM by_technician
"""

# mart_category_sla — aderência a SLA por categoria dentro de cada ciclo.
SQL_MART_CATEGORY_SLA = """
WITH base AS (
    SELECT
        cycle,
        category,
        COUNT(*)                                              AS total_tickets,
        ROUND(AVG(CASE WHEN status = 'resolved' THEN resolution_hours END), 2) AS avg_resolution_hours,
        ROUND(AVG(CASE WHEN within_sla THEN 1.0 WHEN NOT within_sla THEN 0.0 END) * 100, 1) AS pct_within_sla
    FROM fact_tickets
    GROUP BY cycle, category
)
SELECT
    cycle,
    category,
    total_tickets,
    avg_resolution_hours,
    pct_within_sla,
    ROUND(100.0 * total_tickets / SUM(total_tickets) OVER (PARTITION BY cycle), 1) AS pct_of_cycle_volume
FROM base
ORDER BY cycle, total_tickets DESC
"""

# mart_daily_volume — volume por dia + média móvel de 7 dias (window fn).
SQL_MART_DAILY_VOLUME = """
WITH daily AS (
    SELECT
        opened_date,
        COUNT(*)                                              AS total_tickets,
        ROUND(AVG(CASE WHEN within_sla THEN 1.0 WHEN NOT within_sla THEN 0.0 END) * 100, 1) AS pct_within_sla
    FROM fact_tickets
    WHERE opened_date IS NOT NULL
    GROUP BY opened_date
)
SELECT
    opened_date,
    total_tickets,
    pct_within_sla,
    ROUND(
        AVG(total_tickets) OVER (
            ORDER BY opened_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ), 1
    ) AS moving_avg_7d
FROM daily
ORDER BY opened_date
"""

MART_MODELS = {
    "mart_cycle_kpi": SQL_MART_CYCLE_KPI,
    "mart_technician_productivity": SQL_MART_TECHNICIAN_PRODUCTIVITY,
    "mart_category_sla": SQL_MART_CATEGORY_SLA,
    "mart_daily_volume": SQL_MART_DAILY_VOLUME,
}

GOLD_MODELS = {"fact_tickets": SQL_FACT_TICKETS, **MART_MODELS}


def build_gold(silver: DataFrame) -> dict[str, DataFrame]:
    """Constrói o fato e todas as marts a partir da silver. Função pura (testável)."""
    spark = silver.sparkSession
    silver.createOrReplaceTempView("silver_tickets")
    fato = spark.sql(SQL_FACT_TICKETS)
    fato.createOrReplaceTempView("fact_tickets")
    models: dict[str, DataFrame] = {"fact_tickets": fato}
    for name, sql in MART_MODELS.items():
        models[name] = spark.sql(sql)
    return models


def run(spark: SparkSession, settings: Settings) -> dict[str, DataFrame]:
    silver = read_table(spark, settings.table_path("silver", "tickets"), settings)
    models = build_gold(silver)
    for name, df in models.items():
        target = settings.table_path("gold", name)
        write_table(df, target, settings, mode="overwrite")
        print(f"[gold] {name}: {df.count()} linhas -> {target}")
    return models
