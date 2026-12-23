"""Camada BRONZE — ingestão crua, fiel à origem, com metadados de carga.

Regras da camada bronze (ADR 0002):
  * ingerir o dado como ele chega, sem limpeza de regra de negócio;
  * **append-only**: cada export é anexado como uma nova carga, nunca
    sobrescrito — a bronze acumula a história dos exports e, com isso, todas
    as versões de cada chamado (auditável e reprocessável);
  * só adicionamos metadados de proveniência (quando/onde foi ingerido).

Este módulo **não conhece origem alguma** (ADR 0004): ele não sabe se o dado
veio de arquivo, de API ou de banco, nem que existe JSON ou CSV. Ele recebe
exports de um adaptador e os anexa. Toda a lógica de "como chegar até o dado"
mora do outro lado da fronteira, em ``adapters/``.

Reingerir o mesmo export gera cargas repetidas na bronze — por design: a
bronze registra o que chegou, e a silver reduz tudo à última versão de cada
chamado.

A única coisa que este módulo confere antes de anexar é o **contrato de
entrada** (``check_export_contract``): que os 16 campos chegaram e que nenhum
nome de coluna é recusado pelo motor de armazenamento. Conferir aqui não é
conhecer origem — o contrato de entrada é o lado de cá da fronteira, e a
conferência vale para todo adaptador, inclusive os que ainda não foram
escritos. Sem ela, um export de ferramenta real morre no write com uma
mensagem do Delta sobre *column mapping*, que não diz nada sobre o contrato.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .adapters import (
    AdapterError,
    SourceAdapter,
    check_export_contract,
    resolve_adapter,
)
from .config import Settings
from .io_utils import write_table


def to_bronze(df: DataFrame, source: str) -> DataFrame:
    """Anexa metadados de ingestão ao dado cru."""
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit(source))
        .withColumn("_source_file", F.input_file_name())
    )


def run(
    spark: SparkSession, settings: Settings, adapter: SourceAdapter | None = None
) -> None:
    """Anexa à bronze cada export entregue pelo adaptador de origem.

    O adaptador é resolvido da configuração quando não vem pronto; recebê-lo
    por argumento é o que permite ao orquestrador resolvê-lo uma vez só.
    """
    adapter = adapter or resolve_adapter(settings)
    target = settings.table_path("bronze", "tickets")

    total = 0
    cargas = 0
    for export in adapter.fetch_exports(spark, settings):
        check_export_contract(export.frame.columns, export.source)
        bronze = to_bronze(export.frame, export.source)
        write_table(bronze, target, settings, mode="append")
        n = bronze.count()
        total += n
        cargas += 1
        print(f"[bronze] +{n} linhas ({export.source}) -> {target}")

    if cargas == 0:
        raise AdapterError(
            f"O adaptador {type(adapter).__name__} não entregou export nenhum. "
            "Sem carga não há o que publicar."
        )
    print(f"[bronze] carga concluída: {total} linhas anexadas em {cargas} export(s)")
