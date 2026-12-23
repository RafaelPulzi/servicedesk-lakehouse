"""Adaptador de CSV de disco — o caso mais comum de quem exporta na mão.

Um diretório, um CSV por export, nomeados em ordem cronológica. É o que sai de
um Service Desk quando alguém clica em "exportar" todo mês.

Este adaptador existe para **provar a fronteira**. Uma fronteira de integração
com uma implementação só não é fronteira: é a forma do único caso que existe, e
o adaptador de referência foi escrito junto com o protocolo, então naturalmente
cabe nele. Se escrever o segundo exigisse mexer no núcleo, o protocolo estaria
errado — e descobrir isso aqui, e não com o primeiro adotante, é o ponto.

Ele declara ``full_export`` porque cada arquivo traz a base inteira na data de
referência dele, o que é o que a reconstrução de edição exige (ADR 0004). Uma
exportação incremental de CSV declararia ``incremental`` e veria a reconstrução
recusada em vez de produzir uma edição plausível e errada.

Opções (em ``source.options``)
------------------------------
  * ``directory`` — **obrigatória**: onde estão os CSVs;
  * ``delimiter`` — separador de campos, padrão ``,``;
  * ``pattern`` — padrão de nome dos arquivos, padrão ``*.csv``;
  * ``encoding`` — codificação, padrão ``UTF-8``.

Não há ``prepare``: os arquivos já existem. Quem os produz é a operação, não o
pipeline — essa é justamente a diferença para o adaptador de referência.

O caminho sem código
--------------------
Este adaptador é o único jeito de adotar o projeto sem escrever Python — e ele
exige um CSV que **já traga os 16 nomes do contrato de entrada**. Nenhuma
ferramenta comercial exporta assim, então na prática há trabalho de planilha
antes: renomear as colunas, acrescentar ``export_date`` como coluna constante,
e deixar vazias as que a origem não exporta (``technician_id`` e
``first_response_minutes`` aceitam nulo).

``reopened`` é a exceção, e vale um aviso: o contrato não o deixa ser nulo,
então a tentação é preencher ``false`` em toda linha. Isso **fabrica métrica
publicada** — ``reopen_rate_pct``, em ``mart_cycle_kpi``, vira 0,0% com cara de
número medido, e checagem nenhuma do gate pega, porque ``false`` é um booleano
válido. Origem que guarda reabertura no histórico do chamado, e não em coluna,
é exatamente o caso em que vale escrever um adaptador: derivar esse campo é o
que um adaptador faz e uma planilha não.
"""
from __future__ import annotations

from pathlib import Path
from typing import Iterator

from pyspark.sql import DataFrame, SparkSession

from .base import CAPABILITY_FULL_EXPORT, AdapterError, Export, SourceAdapter

OPTION_DEFAULTS: dict[str, str] = {
    "delimiter": ",",
    "pattern": "*.csv",
    "encoding": "UTF-8",
}
REQUIRED_OPTIONS = ("directory",)


class CsvAdapterError(AdapterError):
    """Configuração ou conteúdo inválido para o adaptador de CSV."""


class CsvFilesAdapter(SourceAdapter):
    """Exports completos lidos de um diretório de CSVs."""

    capability = CAPABILITY_FULL_EXPORT

    # --- opções ------------------------------------------------------------
    def _options(self, settings) -> dict[str, str]:  # noqa: ANN001
        """Lê e valida as opções. O adaptador é dono delas, não o núcleo."""
        raw = settings.source_options
        conhecidas = {*REQUIRED_OPTIONS, *OPTION_DEFAULTS}

        desconhecidas = sorted(set(raw) - conhecidas)
        if desconhecidas:
            raise CsvAdapterError(
                f"source.options: opção(ões) desconhecida(s) {desconhecidas} para o "
                f"adaptador de CSV. Aceitas: {', '.join(sorted(conhecidas))}."
            )

        faltando = [o for o in REQUIRED_OPTIONS if not str(raw.get(o, "")).strip()]
        if faltando:
            raise CsvAdapterError(
                f"source.options.{faltando[0]} é obrigatória para o adaptador de "
                "CSV: é o diretório de onde os exports são lidos."
            )

        return {**OPTION_DEFAULTS, **{k: str(v) for k, v in raw.items()}}

    def validate_options(self, settings) -> None:  # noqa: ANN001
        """Gancho de fail-fast do protocolo: resolver já é validar.

        A checagem de que o diretório **existe** não vem aqui, e sim em
        ``prepare``: validar configuração é olhar o YAML, e tocar o disco é
        outra coisa. Um diretório que some entre a validação e a leitura não é
        erro de configuração.
        """
        self._options(settings)

    def prepare(self, settings) -> None:  # noqa: ANN001
        """Não materializa nada — só confere que há de onde ler.

        A checagem mora aqui porque esta etapa roda **antes** do Spark: um
        diretório errado falha em um segundo, e não depois de subir a sessão.
        """
        opts = self._options(settings)
        directory = Path(opts["directory"])
        if not directory.is_dir():
            raise CsvAdapterError(
                f"source.options.directory = {opts['directory']!r} não é um "
                "diretório. O adaptador de CSV lê exports já existentes; ele não "
                "os produz."
            )
        print(
            f"[source:csv_files] lendo exports de {directory} "
            f"(padrão {opts['pattern']})"
        )

    # --- leitura -----------------------------------------------------------
    def fetch_exports(self, spark: SparkSession, settings) -> Iterator[Export]:  # noqa: ANN001
        opts = self._options(settings)
        for source in self._export_files(opts):
            yield Export(frame=self._read(spark, opts, source), source=source)

    def _export_files(self, opts: dict[str, str]) -> list[str]:
        """Os CSVs, em ordem de nome — que é a ordem cronológica se o nome
        carrega a data (``tickets_2026-01-31.csv``), a convenção usual."""
        directory = Path(opts["directory"])
        if not directory.is_dir():
            raise CsvAdapterError(
                f"source.options.directory = {opts['directory']!r} não é um diretório."
            )
        arquivos = sorted(str(f) for f in directory.glob(opts["pattern"]))
        if not arquivos:
            raise CsvAdapterError(
                f"Nenhum arquivo {opts['pattern']!r} em {opts['directory']!r}. "
                "Sem export não há o que publicar — e publicar uma gold vazia "
                "seria pior que falhar."
            )
        return arquivos

    def _read(self, spark: SparkSession, opts: dict[str, str], source: str) -> DataFrame:
        """Lê um CSV como strings.

        Tudo vem como texto de propósito: tipagem é da silver, e é lá que ela
        tem o gate de qualidade por trás. Inferir tipo aqui faria cada arquivo
        decidir o seu, e um CSV com uma coluna toda vazia mudaria o esquema da
        carga.
        """
        return (
            spark.read.option("header", True)
            .option("sep", opts["delimiter"])
            .option("encoding", opts["encoding"])
            .option("inferSchema", False)
            .csv(source)
        )
