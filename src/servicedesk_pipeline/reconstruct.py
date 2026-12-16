"""Reconstrução "como publicado" — a edição do relatório de um ciclo passado.

A competência de um chamado é o mês da sua abertura, então a edição de um
ciclo muda retroativamente a cada recálculo (ver spec: issue #1). A bronze é
append-only de exports completos (ADR 0002), logo toda versão de todo chamado
está preservada — reconstruir a edição é só restringir o universo de exports:

  1. localizar o export do ciclo alvo: a maior ``export_date`` da bronze cuja
     competência (mês da data de referência) é o ciclo;
  2. cortar a bronze em ``export_date <=`` essa data;
  3. compor as transformações puras já existentes (``clean`` da silver e
     ``build_gold`` da gold) sobre a bronze cortada.

Nenhuma regra de negócio é duplicada: a dedup "última versão por chamado"
passa a valer dentro do universo cortado, e a ``reference_date`` do fato
(``MAX(export_date)`` da silver) cai naturalmente no export do ciclo — então
backlog e backlog estourado são medidos contra o relógio da época.

A edição expõe também a silver reconstruída, porque o gate de qualidade
(ADR 0001) roda sobre ela antes de qualquer escrita.
"""
from __future__ import annotations

from typing import NamedTuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import cycles, quality_checks
from .adapters import CAPABILITY_FULL_EXPORT, require_capability
from .config import Settings
from .io_utils import read_table, write_table
from .transform_gold import build_gold
from .transform_silver import clean


class CicloSemExportError(ValueError):
    """O ciclo pedido não tem export correspondente na bronze."""


# A razão pela qual esta funcionalidade exige entrega completa. Fica como
# constante porque é ela que a mensagem de erro precisa dizer ao adotante.
_RAZAO_FULL_EXPORT = (
    "o corte por data de referência só reproduz o universo de chamados da época "
    "se cada entrega da origem for completa. Numa origem incremental, a ausência "
    "de um chamado num lote não significa que ele não existia — pode ser apenas "
    "que não mudou. O corte produziria uma edição plausível e errada, e ninguém "
    "notaria. Uma reconstrução silenciosamente incorreta é pior que uma "
    "funcionalidade indisponível"
)
_FUNCIONALIDADE = "A reconstrução de edição"


class Edicao(NamedTuple):
    """O relatório de um ciclo como publicado: silver, fato e marts."""

    ciclo: str
    silver: DataFrame
    models: dict[str, DataFrame]


def reconstruct_edition(bronze: DataFrame, ciclo: str, settings: Settings) -> Edicao:
    """Reconstrói a edição do `ciclo` a partir da bronze. Função pura (sem IO).

    Recusa origem que não entregue exports completos **antes** de olhar a
    bronze: a verificação é a primeira coisa que acontece aqui, e não depois de
    um `collect` (ver ADR 0004).
    """
    require_capability(
        settings, CAPABILITY_FULL_EXPORT, _FUNCIONALIDADE, _RAZAO_FULL_EXPORT
    )

    exports = (
        bronze.select(F.to_timestamp("export_date").alias("export_date"))
        .where(F.col("export_date").isNotNull())
        .withColumn("ciclo", cycles.cycle_id("export_date"))
        .groupBy("ciclo")
        .agg(F.max("export_date").alias("export_do_ciclo"))
        .collect()
    )
    por_ciclo = {r["ciclo"]: r["export_do_ciclo"] for r in exports}
    if ciclo not in por_ciclo:
        disponiveis = ", ".join(sorted(por_ciclo)) or "nenhum"
        raise CicloSemExportError(
            f"Ciclo {ciclo} sem export na bronze. Ciclos disponíveis: {disponiveis}."
        )

    # Universo da edição: só o que era conhecido até o export do ciclo alvo.
    corte = por_ciclo[ciclo]
    bronze_cortada = bronze.where(F.to_timestamp("export_date") <= F.lit(corte))

    silver = clean(bronze_cortada, settings)
    # As marts do adotante entram aqui também: uma edição reconstruída que
    # trouxesse menos marts que a execução normal seria uma gold diferente com
    # cara de igual.
    return Edicao(
        ciclo=ciclo, silver=silver, models=build_gold(silver, settings.extra_marts)
    )


def run(spark: SparkSession, settings: Settings, ciclo: str) -> Edicao:
    """Reconstrói a edição do `ciclo` a partir da bronze e publica na gold.

    As tabelas da edição vão para a camada gold com nomes sufixados pelo
    ciclo (ex.: ``fact_tickets_2026-01``) — re-executável: overwrite da
    própria edição. A visão atual da gold e o Postgres não são tocados.
    """
    # Antes de LER a bronze, e não só antes de escrever: ler uma tabela grande
    # para então recusar a operação é desperdício com cara de trabalho.
    # `reconstruct_edition` verifica de novo, porque precisa ser segura sozinha.
    require_capability(
        settings, CAPABILITY_FULL_EXPORT, _FUNCIONALIDADE, _RAZAO_FULL_EXPORT
    )

    bronze = read_table(spark, settings.table_path("bronze", "tickets"), settings)
    edicao = reconstruct_edition(bronze, ciclo, settings)

    # Gate de qualidade sobre a silver reconstruída ANTES de qualquer escrita
    # (ADR 0001): falhou, nada da edição é publicado.
    quality_checks.assert_all(quality_checks.check_silver(edicao.silver, settings))

    for name, df in edicao.models.items():
        target = settings.table_path("gold", f"{name}_{ciclo}")
        write_table(df, target, settings, mode="overwrite")
        print(f"[reconstruct] {name}_{ciclo}: {df.count()} linhas -> {target}")
    return edicao
