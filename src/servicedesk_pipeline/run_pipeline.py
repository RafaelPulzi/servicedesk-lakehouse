"""Orquestrador do pipeline ponta a ponta.

Uso:
    python -m servicedesk_pipeline.run_pipeline                 # fluxo completo
    python -m servicedesk_pipeline.run_pipeline --steps bronze silver gold
    python -m servicedesk_pipeline.run_pipeline --no-postgres   # sem camada de consumo
    python -m servicedesk_pipeline.run_pipeline --rebuild-cycle 2026-01

Etapas: source -> bronze -> silver -> quality -> gold -> postgres.
A etapa 'source' pede ao adaptador de origem que materialize a carga dele —
no adaptador de referência, simular os chamados e gravar os arquivos raw.
Um adaptador de API não tem o que materializar e a etapa não faz nada.
Com --rebuild-cycle executa SOMENTE a reconstrução "como publicado" da
edição do ciclo (bronze -> gate de qualidade -> gold sufixada pelo ciclo),
sem tocar a visão atual nem o Postgres.
Em produção este mesmo módulo é chamado como um Databricks Job (ver
notebooks/databricks_job.py) ou agendado via Airflow.
"""
from __future__ import annotations

import argparse
import time

from . import ingest_bronze, load_postgres, quality_checks
from . import reconstruct, transform_gold, transform_silver
from .adapters import resolve_adapter
from .config import load_settings
from .settings_schema import validate_settings
from .io_utils import read_table
from .spark_session import build_spark

ALL_STEPS = ["source", "bronze", "silver", "quality", "gold", "postgres"]


def build_parser() -> argparse.ArgumentParser:
    """O parser da CLI, separado para poder ser testado sem rodar o pipeline."""
    parser = argparse.ArgumentParser(description="Pipeline lakehouse de chamados de Service Desk")
    parser.add_argument("--steps", nargs="+", choices=ALL_STEPS, default=ALL_STEPS)
    parser.add_argument("--no-postgres", action="store_true", help="pula a carga no Postgres")
    parser.add_argument("--config", default=None, help="caminho alternativo de settings.yaml")
    parser.add_argument(
        # `--reconstruir-ciclo` era o nome original e segue funcionando: havia
        # quem já tivesse automatizado o comando. A 2.0.0 passa a superfície
        # pública para inglês, e esta era a última flag em pt-BR.
        "--rebuild-cycle",
        "--reconstruir-ciclo",
        dest="rebuild_cycle",
        metavar="YYYY-MM",
        default=None,
        help="reconstrói a edição 'como publicado' do ciclo e grava na gold "
        "sufixada pelo ciclo; executa somente a reconstrução",
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)

    if argv is not None and "--reconstruir-ciclo" in argv:
        print(
            "[aviso] --reconstruir-ciclo foi renomeada para --rebuild-cycle na "
            "2.0.0, junto do resto da superfície pública. O nome antigo ainda "
            "funciona e será removido numa versão maior futura."
        )

    settings = load_settings(args.config)
    # Configuração errada falha AQUI: antes do adaptador, antes do Spark, antes
    # de qualquer escrita. A mensagem aponta a chave e o valor aceito (issue #10).
    validate_settings(settings)

    if args.rebuild_cycle:
        ciclo = args.rebuild_cycle
        print(f"== reconstrução da edição {ciclo} | backend={settings.backend} "
              f"formato={settings.table_format} ==")
        t0 = time.time()
        spark = build_spark(settings)
        try:
            reconstruct.run(spark, settings, ciclo)
        finally:
            spark.stop()
        print(f"== concluído em {time.time() - t0:.1f}s ==")
        return

    steps = [s for s in args.steps if not (args.no_postgres and s == "postgres")]

    # O adaptador é resolvido ANTES de qualquer trabalho: configuração de
    # origem errada tem que falhar agora, não depois de subir o Spark.
    adapter = resolve_adapter(settings)
    print(
        f"== pipeline | origem={type(adapter).__name__} ({adapter.capability}) "
        f"backend={settings.backend} formato={settings.table_format} =="
    )
    t0 = time.time()

    # 'source' não precisa de Spark: é o adaptador materializando a carga dele.
    if "source" in steps:
        adapter.prepare(settings)

    spark = build_spark(settings)
    try:
        if "bronze" in steps:
            ingest_bronze.run(spark, settings, adapter)

        if "silver" in steps:
            transform_silver.run(spark, settings)

        if "quality" in steps:
            # Revalida a silver persistida. O gate principal roda DENTRO da
            # etapa silver, antes do write (ADR 0001); este passo existe para
            # auditar a tabela publicada ou rodar as checagens isoladamente.
            silver = read_table(spark, settings.table_path("silver", "tickets"), settings)
            quality_checks.assert_all(quality_checks.check_silver(silver, settings))

        if "gold" in steps:
            transform_gold.run(spark, settings)

        if "postgres" in steps:
            load_postgres.run(spark, settings)
    finally:
        spark.stop()

    print(f"== concluído em {time.time() - t0:.1f}s ==")


if __name__ == "__main__":
    main()
