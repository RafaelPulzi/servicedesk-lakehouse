"""Adaptador de referência — a origem simulada, como implementação do contrato.

Este módulo deixou de ser "o simulador do projeto" e passou a ser o **exemplo
que o adotante lê para escrever o dele**. Ele é curto de propósito: se escrever
um adaptador exigisse muito mais do que isto, a fronteira estaria no lugar
errado.

Ele declara ``full_export`` porque entrega toda a base a cada ciclo — é o que
habilita a reconstrução de edição. Uma origem incremental declararia
``incremental`` e veria essa funcionalidade recusada, em vez de produzir uma
edição plausível e errada (ADR 0004).

Duas responsabilidades, e a separação entre elas é o que o adotante precisa
enxergar:

  * ``prepare`` — materializa a carga. Aqui, simular os chamados e gravar um
    arquivo raw por export. Um adaptador de API não tem o que preparar;
  * ``fetch_exports`` — lê a carga e entrega os exports no contrato de entrada.
    Aqui, um arquivo por export; num Jira, uma consulta paginada.

O formato dos arquivos raw é assunto **dele**, não do núcleo: `ingest_bronze`
não sabe que existe JSON ou CSV.
"""
from __future__ import annotations

from pathlib import Path
from typing import Iterator

from pyspark.sql import DataFrame, SparkSession

from .. import generate_data
from .base import CAPABILITY_FULL_EXPORT, Export, SourceAdapter


class ReferenceAdapter(SourceAdapter):
    """Origem simulada: exports mensais completos, gravados como arquivos raw."""

    capability = CAPABILITY_FULL_EXPORT

    # --- materialização --------------------------------------------------
    def prepare(self, settings) -> None:  # noqa: ANN001
        exports = generate_data.generate_exports(
            settings.tickets_per_run, cycles=settings.cycles
        )
        targets = generate_data.write_raw(
            exports, settings.raw_path(), settings.raw_format
        )
        total = sum(len(e["tickets"]) for e in exports)
        print(
            f"[source:reference] {len(targets)} exports, {total} registros "
            f"-> {settings.raw_path()}"
        )

    # --- leitura -----------------------------------------------------------
    def fetch_exports(self, spark: SparkSession, settings) -> Iterator[Export]:  # noqa: ANN001
        for source in self._export_files(settings):
            yield Export(frame=self._read(spark, settings, source), source=source)

    def _export_files(self, settings) -> list[str]:  # noqa: ANN001
        """Arquivos de export, em ordem cronológica.

        No backend local listamos arquivo a arquivo para ingerir export a
        export; no S3 devolvemos o diretório inteiro (o Spark lista por baixo)
        — a identidade de cada export segue garantida pela própria coluna
        ``export_date`` do dado.
        """
        if settings.backend == "s3":
            return [settings.raw_path()]
        pattern = "*.jsonl" if settings.raw_format == "json" else "*.csv"
        return sorted(str(f) for f in Path(settings.raw_path()).glob(pattern))

    def _read(self, spark: SparkSession, settings, source: str) -> DataFrame:  # noqa: ANN001
        if settings.raw_format == "json":
            return spark.read.json(source)  # JSON lines
        return spark.read.option("header", True).csv(source)
