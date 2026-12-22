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

Opções (em ``source.options``)
------------------------------
  * ``raw_format`` — ``json`` (JSON lines) ou ``csv``, padrão ``json``;
  * ``tickets_per_run`` — chamados simulados no período, padrão ``20000``;
  * ``cycles`` — exports mensais gerados, padrão ``6`` (1 arquivo raw por ciclo).

Até a 1.x estas três moravam numa seção ``ingestion`` no topo do YAML, herança
de quando este adaptador **era** o pipeline. Elas são opções deste adaptador e
de mais nenhum — um adaptador de Jira não tem o que fazer com
``tickets_per_run`` — e estar no topo fazia o núcleo conhecê-las, contra o
ADR 0004. Na 2.0.0 desceram para ``source.options``, onde as de qualquer outro
adaptador sempre estiveram.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Iterator

from pyspark.sql import DataFrame, SparkSession

from .. import generate_data
from .base import CAPABILITY_FULL_EXPORT, AdapterError, Export, SourceAdapter

OPTION_DEFAULTS: dict[str, Any] = {
    "raw_format": "json",
    "tickets_per_run": 20000,
    "cycles": 6,
}
RAW_FORMATS = ("json", "csv")

# Overrides de ambiente das opções deste adaptador. Ficam aqui, e não no
# `Settings`, porque são opções DELE: o núcleo não sabe que `CYCLES` existe.
# Seguem funcionando como na 1.x — o CI usa `TICKETS_PER_RUN`.
OPTION_ENV_VARS: dict[str, str] = {
    "tickets_per_run": "TICKETS_PER_RUN",
    "cycles": "CYCLES",
}


class ReferenceAdapterError(AdapterError):
    """Configuração inválida para o adaptador de referência."""


class ReferenceAdapter(SourceAdapter):
    """Origem simulada: exports mensais completos, gravados como arquivos raw."""

    capability = CAPABILITY_FULL_EXPORT

    # --- opções ------------------------------------------------------------
    def options(self, settings) -> dict[str, Any]:  # noqa: ANN001
        """Lê e valida as opções. O adaptador é dono delas, não o núcleo.

        Pública porque o notebook de produção e o gerador avulso precisam das
        mesmas opções resolvidas, e duplicar a resolução deixaria os defaults
        em dois lugares.
        """
        raw = settings.source_options

        desconhecidas = sorted(set(raw) - set(OPTION_DEFAULTS))
        if desconhecidas:
            raise ReferenceAdapterError(
                f"source.options: opção(ões) desconhecida(s) {desconhecidas} para o "
                f"adaptador de referência. Aceitas: "
                f"{', '.join(sorted(OPTION_DEFAULTS))}."
            )

        opts = {**OPTION_DEFAULTS, **raw}
        for chave, env in OPTION_ENV_VARS.items():
            if os.getenv(env) is not None:
                opts[chave] = os.environ[env]

        if opts["raw_format"] not in RAW_FORMATS:
            raise ReferenceAdapterError(
                f"source.options.raw_format = {opts['raw_format']!r} é desconhecido. "
                f"Aceitos: {', '.join(RAW_FORMATS)}."
            )

        for chave in ("tickets_per_run", "cycles"):
            try:
                valor = int(opts[chave])
            except (TypeError, ValueError):
                raise ReferenceAdapterError(
                    f"source.options.{chave} = {opts[chave]!r} não é um inteiro."
                ) from None
            if valor <= 0:
                raise ReferenceAdapterError(
                    f"source.options.{chave} = {valor} precisa ser maior que zero: "
                    "sem chamado simulado não há export, e publicar uma gold vazia "
                    "seria pior que falhar."
                )
            opts[chave] = valor

        return opts

    def validate_options(self, settings) -> None:  # noqa: ANN001
        """Gancho de fail-fast do protocolo: resolver já é validar."""
        self.options(settings)

    # --- materialização --------------------------------------------------
    def prepare(self, settings) -> None:  # noqa: ANN001
        opts = self.options(settings)
        exports = generate_data.generate_exports(
            opts["tickets_per_run"], cycles=opts["cycles"]
        )
        targets = generate_data.write_raw(
            exports, settings.raw_path(), opts["raw_format"]
        )
        total = sum(len(e["tickets"]) for e in exports)
        print(
            f"[source:reference] {len(targets)} exports, {total} registros "
            f"-> {settings.raw_path()}"
        )

    # --- leitura -----------------------------------------------------------
    def fetch_exports(self, spark: SparkSession, settings) -> Iterator[Export]:  # noqa: ANN001
        opts = self.options(settings)
        for source in self._export_files(settings, opts):
            yield Export(frame=self._read(spark, opts, source), source=source)

    def _export_files(self, settings, opts: dict[str, Any]) -> list[str]:  # noqa: ANN001
        """Arquivos de export, em ordem cronológica.

        No backend local listamos arquivo a arquivo para ingerir export a
        export; no S3 devolvemos o diretório inteiro (o Spark lista por baixo)
        — a identidade de cada export segue garantida pela própria coluna
        ``export_date`` do dado.
        """
        if settings.backend == "s3":
            return [settings.raw_path()]
        pattern = "*.jsonl" if opts["raw_format"] == "json" else "*.csv"
        return sorted(str(f) for f in Path(settings.raw_path()).glob(pattern))

    def _read(self, spark: SparkSession, opts: dict[str, Any], source: str) -> DataFrame:
        if opts["raw_format"] == "json":
            return spark.read.json(source)  # JSON lines
        return spark.read.option("header", True).csv(source)
