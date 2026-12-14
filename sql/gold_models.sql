-- ============================================================================
-- Modelos da camada GOLD (documentação do SQL analítico)
-- ----------------------------------------------------------------------------
-- Estas são as mesmas consultas executadas por transform_gold.py via Spark SQL.
-- A camada silver é exposta como `silver_tickets`; o fato, como `fact_tickets`.
-- Destaque: CTEs e window functions (RANK particionado, AVG OVER, média móvel).
--
-- Semântica (GLOSSARY.md):
--   * competência = mês de ABERTURA do chamado (o ciclo do relatório);
--   * métricas de SLA/resolução/satisfação contam só Resolvidos — o padrão
--     AVG(CASE WHEN x THEN 1.0 WHEN NOT x THEN 0.0 END) preserva nulos, para
--     que cancelados/abertos não entrem no denominador;
--   * backlog estourado é medido contra a data de referência do export mais
--     recente, nunca contra o relógio de quem roda a consulta.
-- ============================================================================

-- fact_tickets — grão: 1 linha por chamado (última versão) -----------------
WITH ref AS (
    SELECT MAX(export_date) AS reference_date FROM silver_tickets
)
SELECT
    t.ticket_id, t.opened_at, t.closed_at, t.opened_date, t.cycle,
    t.channel, t.category, t.priority, t.technician_id, t.technician_name,
    t.site, t.status, t.reopened,
    t.first_response_minutes, t.first_response_hours,
    t.first_response_sla_hours, t.within_first_response_sla,
    t.resolution_minutes, t.resolution_hours, t.sla_hours, t.within_sla,
    t.satisfaction_score, r.reference_date,
    CASE WHEN t.status IN ('Aberto', 'Em Andamento')
         THEN ROUND((unix_timestamp(r.reference_date) - unix_timestamp(t.opened_at)) / 3600.0, 2)
    END AS age_hours,
    CASE WHEN t.status IN ('Aberto', 'Em Andamento')
         THEN (unix_timestamp(r.reference_date) - unix_timestamp(t.opened_at)) / 3600.0 > t.sla_hours
         ELSE false
    END AS breached_backlog
FROM silver_tickets t
CROSS JOIN ref r;

-- mart_cycle_kpi — o "cabeçalho" do relatório, 1 linha por competência ------
SELECT
    cycle,
    COUNT(*)                                                      AS total_tickets,
    SUM(CASE WHEN status = 'Resolvido' THEN 1 ELSE 0 END)         AS resolved,
    SUM(CASE WHEN status = 'Cancelado' THEN 1 ELSE 0 END)         AS cancelled,
    SUM(CASE WHEN status IN ('Aberto', 'Em Andamento') THEN 1 ELSE 0 END) AS backlog,
    SUM(CASE WHEN breached_backlog THEN 1 ELSE 0 END)            AS breached_backlog,
    ROUND(AVG(CASE WHEN within_sla THEN 1.0 WHEN NOT within_sla THEN 0.0 END) * 100, 1) AS pct_within_sla,
    ROUND(AVG(CASE WHEN within_first_response_sla THEN 1.0 WHEN NOT within_first_response_sla THEN 0.0 END) * 100, 1) AS pct_within_first_response_sla,
    ROUND(AVG(CASE WHEN status = 'Resolvido' THEN resolution_hours END), 2)             AS avg_resolution_hours,
    ROUND(AVG(CASE WHEN status = 'Resolvido' THEN CAST(satisfaction_score AS DOUBLE) END), 2) AS avg_satisfaction,
    ROUND(AVG(CASE WHEN status = 'Resolvido' THEN CASE WHEN reopened THEN 1.0 ELSE 0.0 END END) * 100, 1) AS reopen_rate_pct,
    COUNT(DISTINCT technician_id)                                 AS active_technicians
FROM fact_tickets
GROUP BY cycle
ORDER BY cycle;

-- mart_technician_productivity — ranking POR CICLO (window particionada) ------
WITH by_technician AS (
    SELECT
        cycle,
        technician_id,
        technician_name,
        COUNT(*)                                              AS total_tickets,
        SUM(CASE WHEN status = 'Resolvido' THEN 1 ELSE 0 END) AS resolved,
        ROUND(AVG(CASE WHEN status = 'Resolvido' THEN resolution_hours END), 2) AS avg_resolution_hours,
        ROUND(AVG(CASE WHEN within_sla THEN 1.0 WHEN NOT within_sla THEN 0.0 END) * 100, 1) AS pct_within_sla,
        ROUND(AVG(CASE WHEN status = 'Resolvido' THEN CAST(satisfaction_score AS DOUBLE) END), 2) AS avg_satisfaction,
        ROUND(AVG(CASE WHEN status = 'Resolvido' THEN CASE WHEN reopened THEN 1.0 ELSE 0.0 END END) * 100, 1) AS reopen_rate_pct
    FROM fact_tickets
    GROUP BY cycle, technician_id, technician_name
)
SELECT
    *,
    RANK() OVER (PARTITION BY cycle ORDER BY resolved DESC)                AS rank_volume,
    RANK() OVER (PARTITION BY cycle ORDER BY pct_within_sla DESC NULLS LAST) AS rank_sla
FROM by_technician;

-- mart_category_sla — aderência a SLA por categoria dentro do ciclo --------
WITH base AS (
    SELECT
        cycle,
        category,
        COUNT(*)                                              AS total_tickets,
        ROUND(AVG(CASE WHEN status = 'Resolvido' THEN resolution_hours END), 2) AS avg_resolution_hours,
        ROUND(AVG(CASE WHEN within_sla THEN 1.0 WHEN NOT within_sla THEN 0.0 END) * 100, 1) AS pct_within_sla
    FROM fact_tickets
    GROUP BY cycle, category
)
SELECT
    cycle, category, total_tickets, avg_resolution_hours, pct_within_sla,
    ROUND(100.0 * total_tickets / SUM(total_tickets) OVER (PARTITION BY cycle), 1) AS pct_of_cycle_volume
FROM base
ORDER BY cycle, total_tickets DESC;

-- mart_daily_volume — volume diário + média móvel de 7 dias ----------------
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
    opened_date, total_tickets, pct_within_sla,
    ROUND(
        AVG(total_tickets) OVER (
            ORDER BY opened_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ), 1
    ) AS moving_avg_7d
FROM daily
ORDER BY opened_date;
