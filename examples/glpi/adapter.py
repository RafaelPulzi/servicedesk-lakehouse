"""Adaptador de exemplo: exports de GLPI em CSV.

Este é o arquivo que um adotante escreve. Ele existe para responder, com
código que roda, a pergunta que todo avaliador faz: *o que exatamente eu
preciso escrever?*

A origem é o export padrão de chamados do GLPI, em CSV com ``;``, um arquivo
por mês, com a base inteira na data do export (por isso ``full_export``). Os
nomes das colunas vêm em português e com espaço e parêntese — o Delta recusa
isso em nome de coluna, e é por isso que renomear é a PRIMEIRA coisa que um
adaptador faz.

As quatro derivações
--------------------
Renomear 12 colunas é mecânico. O trabalho de verdade são os quatro campos do
contrato que o export **não traz como coluna** — e é exatamente por eles que
mapeamento declarativo de coluna não substitui um adaptador (ADR 0004):

* ``export_date`` — nenhuma ferramenta exporta a própria data de referência.
  Vem do **nome do arquivo** (``chamados_2026-03-31.csv``), que é a convenção
  de quem exporta todo mês. Se a sua operação nomeia diferente, é esta função
  que você troca.
* ``reopened`` — o GLPI conta reaberturas numa coluna numérica; o contrato quer
  um booleano. ``Reaberturas > 0``. Sem essa coluna no seu export, veja o aviso
  sobre ``reopen_rate_pct`` no README do exemplo: preencher ``false`` em massa
  fabrica métrica.
* ``first_response_minutes`` — o GLPI dá o *instante* do primeiro contato, não a
  duração. A diferença em minutos contra a abertura. Vazio quando não houve
  primeiro contato ainda, e vazio é resposta válida: o contrato aceita nulo, e
  o chamado sai do universo da métrica em vez de entrar com número inventado.
* ``technician_id`` — o export traz só o NOME do técnico. Derivamos um
  identificador estável a partir dele, e isso tem um custo honesto: dois
  técnicos homônimos viram um só, e um técnico que muda de nome vira dois. Numa
  operação real você troca esta função por uma consulta à base de usuários do
  GLPI. Está aqui para mostrar onde a decisão mora, não para fingir que é
  trivial.
"""
from __future__ import annotations

import re
import unicodedata
from pathlib import Path
from typing import Iterator

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from servicedesk_pipeline.adapters.base import (
    CAPABILITY_FULL_EXPORT,
    AdapterError,
    Export,
    SourceAdapter,
)

# nome da coluna no GLPI -> campo do contrato de entrada
RENOMEACOES: dict[str, str] = {
    "ID": "ticket_id",
    "Status": "status",
    "Prioridade": "priority",
    "Categoria": "category",
    "Origem da requisição": "channel",
    "Localização": "site",
    "Técnico": "technician_name",
    "Requerente": "requester_id",
    "Data de abertura": "opened_at",
    "Data de solução": "closed_at",
    "Tempo de solução (minutos)": "resolution_minutes",
    "Pesquisa de satisfação": "satisfaction_score",
}

# Colunas que o adaptador consome para derivar, e que não vão para a bronze com
# o nome original — mantê-las criaria coluna com espaço, que o Delta recusa.
CONSUMIDAS = ("Título", "Data da primeira resposta", "Reaberturas")

OPTION_DEFAULTS: dict[str, str] = {"pattern": "chamados_*.csv", "delimiter": ";"}
REQUIRED_OPTIONS = ("directory",)

# chamados_2026-03-31.csv -> 2026-03-31
DATA_NO_NOME = re.compile(r"(\d{4}-\d{2}-\d{2})")


class GlpiAdapterError(AdapterError):
    """Configuração ou arquivo inválido para o adaptador de exemplo do GLPI."""


def identificador_de_tecnico(nome: str) -> str:
    """"Ana Souza" -> "ana-souza". Ver a ressalva no docstring do módulo."""
    sem_acento = unicodedata.normalize("NFKD", nome).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "-", sem_acento.lower()).strip("-")


class GlpiCsvAdapter(SourceAdapter):
    """Exports mensais de GLPI, lidos de um diretório."""

    capability = CAPABILITY_FULL_EXPORT

    # --- opções ------------------------------------------------------------
    def _options(self, settings) -> dict[str, str]:  # noqa: ANN001
        raw = settings.source_options
        conhecidas = {*REQUIRED_OPTIONS, *OPTION_DEFAULTS}
        desconhecidas = sorted(set(raw) - conhecidas)
        if desconhecidas:
            raise GlpiAdapterError(
                f"source.options: opção(ões) desconhecida(s) {desconhecidas} para o "
                f"adaptador do GLPI. Aceitas: {', '.join(sorted(conhecidas))}."
            )
        if not str(raw.get("directory", "")).strip():
            raise GlpiAdapterError(
                "source.options.directory é obrigatória: é o diretório de onde os "
                "exports do GLPI são lidos."
            )
        return {**OPTION_DEFAULTS, **{k: str(v) for k, v in raw.items()}}

    def validate_options(self, settings) -> None:  # noqa: ANN001
        self._options(settings)

    def prepare(self, settings) -> None:  # noqa: ANN001
        opts = self._options(settings)
        directory = Path(opts["directory"])
        if not directory.is_dir():
            raise GlpiAdapterError(
                f"source.options.directory = {opts['directory']!r} não é um "
                "diretório. Este adaptador lê exports que a operação já produziu."
            )
        print(f"[source:glpi] lendo exports de {directory} (padrão {opts['pattern']})")

    # --- leitura -----------------------------------------------------------
    def fetch_exports(self, spark: SparkSession, settings) -> Iterator[Export]:  # noqa: ANN001
        opts = self._options(settings)
        for arquivo in self._arquivos(opts):
            yield Export(
                frame=self._normalizar(self._ler(spark, opts, arquivo), arquivo),
                source=arquivo,
            )

    def _arquivos(self, opts: dict[str, str]) -> list[str]:
        directory = Path(opts["directory"])
        arquivos = sorted(str(f) for f in directory.glob(opts["pattern"]))
        if not arquivos:
            raise GlpiAdapterError(
                f"Nenhum arquivo {opts['pattern']!r} em {opts['directory']!r}. "
                "Sem export não há o que publicar."
            )
        for arquivo in arquivos:
            if not DATA_NO_NOME.search(Path(arquivo).name):
                raise GlpiAdapterError(
                    f"{Path(arquivo).name!r} não tem data no nome. A data de "
                    "referência do export vem do nome do arquivo (AAAA-MM-DD), "
                    "porque o GLPI não a exporta como coluna."
                )
        return arquivos

    def _ler(self, spark: SparkSession, opts: dict[str, str], arquivo: str) -> DataFrame:
        """Tudo como texto: tipar é trabalho da silver, que tem o gate atrás."""
        return (
            spark.read.option("header", True)
            .option("sep", opts["delimiter"])
            .option("encoding", "UTF-8")
            .option("inferSchema", False)
            .csv(arquivo)
        )

    # --- normalização para o contrato de entrada ----------------------------
    def _normalizar(self, df: DataFrame, arquivo: str) -> DataFrame:
        faltando = sorted(
            c for c in (*RENOMEACOES, *CONSUMIDAS) if c not in df.columns
        )
        if faltando:
            raise GlpiAdapterError(
                f"{Path(arquivo).name}: o export não tem a(s) coluna(s) "
                f"{faltando}. Este adaptador espera o export padrão de chamados "
                "do GLPI; se o seu tem outras colunas, é RENOMEACOES que muda."
            )

        for origem, destino in RENOMEACOES.items():
            df = df.withColumnRenamed(origem, destino)

        return (
            df.withColumn("export_date", F.lit(self._data_do_export(arquivo)))
            .withColumn("reopened", self._reaberto())
            .withColumn("first_response_minutes", self._minutos_ate_a_primeira_resposta())
            .withColumn("technician_id", self._identificador_do_tecnico())
            .drop(*CONSUMIDAS)
        )

    @staticmethod
    def _data_do_export(arquivo: str) -> str:
        achado = DATA_NO_NOME.search(Path(arquivo).name)
        assert achado is not None  # _arquivos já recusou o que não casa
        return f"{achado.group(1)} 23:59:59"

    @staticmethod
    def _reaberto() -> Column:
        """``Reaberturas`` é contagem; o contrato quer booleano."""
        return F.coalesce(F.col("Reaberturas").cast("int"), F.lit(0)) > F.lit(0)

    @staticmethod
    def _minutos_ate_a_primeira_resposta() -> Column:
        """O GLPI dá o instante; o contrato quer a duração.

        Nulo quando ainda não houve primeiro contato — e nulo é a resposta
        certa: o chamado fica fora do universo da métrica, em vez de entrar com
        um número inventado.
        """
        primeira = F.to_timestamp("Data da primeira resposta")
        abertura = F.to_timestamp("opened_at")
        return F.when(
            primeira.isNotNull(),
            (primeira.cast("long") - abertura.cast("long")) / F.lit(60),
        ).cast("int")

    @staticmethod
    def _identificador_do_tecnico() -> Column:
        """Nome -> identificador. Homônimo vira um só; veja o docstring."""
        sem_acento = F.translate(
            F.lower(F.col("technician_name")),
            "áàâãäéèêëíìîïóòôõöúùûüçñ",
            "aaaaaeeeeiiiiooooouuuucn",
        )
        return F.when(
            F.col("technician_name").isNotNull(),
            F.regexp_replace(sem_acento, "[^a-z0-9]+", "-"),
        )
