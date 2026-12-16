"""Camada SILVER — dado limpo, tipado, deduplicado e com regras de negócio.

O que a silver resolve, em cima da bronze:
  * padroniza ``category`` (trim + Title Case) e tipos de data;
  * traduz os valores de status da origem para os **códigos canônicos**, pelo
    mapa da configuração — a fronteira de tradução do projeto;
  * reduz cada ``ticket_id`` à sua **última versão** (o mesmo chamado aparece
    em exports sucessivos com estados diferentes — vale o export mais recente);
  * descarta registros com duração inválida (resolution < 0);
  * deriva colunas de análise (resolution_hours, competência, partições) e as
    duas flags de SLA. ``within_sla`` (resolução) só existe para chamados
    Resolvidos: cancelados e abertos ficam fora do universo da métrica.
    ``within_first_response_sla`` tem universo diferente — só exige primeira
    resposta registrada, porque o primeiro contato acontece com o chamado
    ainda aberto (ver GLOSSARY.md).

O gate de qualidade roda ANTES da escrita: se uma checagem crítica falha, nem
a silver é persistida (ADR 0001).
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from . import cycles, quality_checks
from .config import Settings
from .domain import STATUS_RESOLVED, canonical_status_expr
from .io_utils import read_table, write_table


def clean(df: DataFrame, settings: Settings) -> DataFrame:
    """Aplica limpeza e deriva colunas. Função pura (testável sem IO)."""
    cleaned = (
        df
        # tipos
        .withColumn("opened_at", F.to_timestamp("opened_at"))
        .withColumn("closed_at", F.to_timestamp("closed_at"))
        .withColumn("export_date", F.to_timestamp("export_date"))
        .withColumn("resolution_minutes", F.col("resolution_minutes").cast("int"))
        .withColumn("first_response_minutes", F.col("first_response_minutes").cast("int"))
        .withColumn("satisfaction_score", F.col("satisfaction_score").cast("int"))
        # O contrato de entrada permite que o adaptador entregue TUDO como texto
        # (ver REQUIRED_FIELDS em adapters/base.py) — um CSV entrega. Sem este
        # cast, `reopened` chegava à gold como string e a taxa de reabertura
        # estourava com erro de tipo. Ficou invisível enquanto a única origem era
        # JSON, onde o booleano já vem tipado.
        .withColumn("reopened", F.col("reopened").cast("boolean"))
        # padroniza texto
        .withColumn("category", F.initcap(F.trim(F.col("category"))))
        .withColumn("priority", F.trim(F.col("priority")))
        .withColumn("status", F.trim(F.col("status")))
    )

    # Tradução para o vocabulário canônico: é AQUI que os valores da origem
    # viram códigos canônicos, e não na bronze — que preserva o que chegou
    # (ADR 0002). Valor não mapeado passa adiante para o gate reclamar dele
    # pelo nome.
    cleaned = cleaned.withColumn("status", canonical_status_expr(settings.status_map))

    # Remove durações impossíveis (dado inválido injetado na origem). Como isso
    # acontece ANTES do dedup, uma versão anterior válida do mesmo chamado
    # sobrevive no lugar da versão corrompida.
    cleaned = cleaned.filter(
        F.col("resolution_minutes").isNull() | (F.col("resolution_minutes") >= 0)
    )

    # Última versão de cada chamado: o export mais recente vence; empates
    # (reenvio do mesmo export) se resolvem pela ingestão mais recente.
    order = [F.col("export_date").desc_nulls_last()]
    if "_ingested_at" in cleaned.columns:
        order.append(F.col("_ingested_at").desc())
    w = Window.partitionBy("ticket_id").orderBy(*order)
    cleaned = (
        cleaned.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # Colunas derivadas.
    # Competência e partições saem do módulo de Ciclo, dono único do conceito
    # (o formato do cycle_id e a âncora de competência moram só lá).
    anchor = settings.cycle_anchor_column
    cleaned = cycles.with_partition_columns(
        cycles.with_competence(cleaned, anchor), anchor
    )
    cleaned = (
        cleaned.withColumn(
            "resolution_hours", F.round(F.col("resolution_minutes") / 60.0, 2)
        )
        .withColumn("opened_date", F.to_date("opened_at"))
        .withColumn(
            "first_response_hours", F.round(F.col("first_response_minutes") / 60.0, 2)
        )
        # Prazos resolvidos pela política de SLA (ADR 0005): chave composta
        # configurável, com fallback explícito — nunca nulos por omissão. O
        # prazo de primeira resposta é independente do de resolução, e é nulo
        # quando a política não o declara.
        .withColumn("sla_hours", settings.sla_policy.resolution_hours_expr())
        .withColumn(
            "first_response_sla_hours", settings.sla_policy.first_response_hours_expr()
        )
        # within_sla só para Resolvidos; cancelados/abertos ficam nulos (fora
        # do universo da métrica — ver GLOSSARY.md "Dentro do SLA").
        .withColumn(
            "within_sla",
            F.when(
                (F.col("status") == STATUS_RESOLVED)
                & F.col("resolution_hours").isNotNull()
                & F.col("sla_hours").isNotNull(),
                F.col("resolution_hours") <= F.col("sla_hours"),
            ),
        )
        # Aderência de primeira resposta: o universo é "tem primeira resposta
        # registrada", e NÃO "está resolvido". Um chamado ainda aberto que foi
        # atendido em 30min cumpriu o prazo de primeira resposta — é a
        # diferença de universo entre os dois SLAs (ver GLOSSARY.md). Quem não
        # tem o dado fica nulo: ausência não é descumprimento.
        .withColumn(
            "within_first_response_sla",
            F.when(
                F.col("first_response_hours").isNotNull()
                & F.col("first_response_sla_hours").isNotNull(),
                F.col("first_response_hours") <= F.col("first_response_sla_hours"),
            ),
        )
    )
    return cleaned


def run(spark, settings: Settings) -> DataFrame:
    bronze = read_table(spark, settings.table_path("bronze", "tickets"), settings)
    silver = clean(bronze, settings)

    # Gate de qualidade ANTES de persistir (ADR 0001): se falhar, a silver
    # anterior permanece intacta e nada a jusante é publicado.
    quality_checks.assert_all(quality_checks.check_silver(silver, settings))

    target = settings.table_path("silver", "tickets")
    write_table(
        silver,
        target,
        settings,
        mode="overwrite",
        partition_by=list(cycles.PARTITION_COLUMNS),
    )
    print(f"[silver] {silver.count()} linhas limpas -> {target}")
    return silver
