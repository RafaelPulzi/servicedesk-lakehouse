"""Ciclo — dono único do conceito de competência no pipeline.

O **ciclo** é o período de competência do relatório gerencial: um mês
(ver GLOSSARY.md). Três perguntas dependem dele e precisam concordar:

  * a que ciclo pertence um chamado (competência, derivada na silver);
  * a que ciclo pertence um export da origem (usado para reconstruir a edição
    de um ciclo passado);
  * como a silver é particionada no lakehouse.

Antes deste módulo as três respostas moravam em lugares diferentes — o formato
``yyyy-MM`` aparecia na reconstrução de edição e de novo na limpeza da silver,
e as colunas de partição eram derivadas inline. Nada disso é configurável
ainda; o problema era não haver **dono**: quem fosse mexer em competência
precisava descobrir os três pontos e mantê-los coerentes de cabeça.

Este módulo é a fonte única. O formato do ``cycle_id`` não existe em nenhum
outro lugar do projeto, e a **âncora de competência** — qual instante do
chamado decide o ciclo dele — é resolvida aqui a partir da configuração:
``opened`` (padrão, o mês de abertura) ou ``closed`` (o mês de encerramento).

A escolha da âncora tem uma consequência que o adotante precisa entender, e
que está dita em "Competência" no GLOSSARY.md:

  * com âncora de **abertura**, a edição de um ciclo muda retroativamente
    conforme os chamados daquele mês vão sendo resolvidos;
  * com âncora de **encerramento**, um chamado ainda aberto não pertence a
    ciclo nenhum, e o **backlog deixa de ser atribuível a um mês**.

Módulo interno: não tem teste próprio. É exercitado através da limpeza da
silver, da construção da gold e da reconstrução de edição, que são as seams
públicas do pipeline (ver "Testing Decisions" da spec: issue #14).
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Formato canônico do identificador de ciclo ("2026-01"). Este é o ÚNICO
# lugar do projeto onde essa string existe: toda derivação de ciclo passa por
# `cycle_id`, e qualquer outra ocorrência é duplicação a ser removida.
CYCLE_FORMAT = "yyyy-MM"

# Nome da coluna de competência na silver e na gold. As queries SQL da gold
# referenciam este nome literalmente, por legibilidade; renomeá-lo é mudança
# coordenada entre este módulo e `sql/gold_models.sql`.
CYCLE_COLUMN = "cycle"

# Colunas de partição da silver, derivadas do instante de competência. Os
# nomes não citam abertura nem encerramento porque a âncora é configurável:
# dizer `opened_year` sob âncora de encerramento seria mentira no esquema.
PARTITION_COLUMNS = ("cycle_year", "cycle_month")

# Âncoras de competência: qual instante do chamado decide o ciclo dele.
ANCHOR_OPENED = "opened"
ANCHOR_CLOSED = "closed"
ANCHORS = {ANCHOR_OPENED: "opened_at", ANCHOR_CLOSED: "closed_at"}
DEFAULT_ANCHOR = ANCHOR_OPENED


class CycleAnchorError(ValueError):
    """Âncora de competência desconhecida na configuração."""


def resolve_anchor(raw: str | None) -> str:
    """Valida a âncora vinda da configuração e devolve a coluna de instante."""
    anchor = (raw or DEFAULT_ANCHOR).strip().lower()
    if anchor not in ANCHORS:
        aceitas = " | ".join(sorted(ANCHORS))
        raise CycleAnchorError(
            f"cycle.anchor inválida: {raw!r}. Aceitas: {aceitas}."
        )
    return ANCHORS[anchor]


def competence_timestamp(anchor_column: str) -> Column:
    """O instante do chamado que decide a que ciclo ele pertence."""
    return F.col(anchor_column)


def cycle_id(timestamp: Column | str) -> Column:
    """O ``cycle_id`` ("YYYY-MM") do ciclo a que um instante pertence.

    Serve tanto para a competência de um chamado quanto para o ciclo de um
    export — são perguntas diferentes sobre instantes diferentes, mas o
    conceito de ciclo é o mesmo, e é por isso que o formato mora num lugar só.
    """
    return F.date_format(timestamp, CYCLE_FORMAT)


def with_competence(df: DataFrame, anchor_column: str) -> DataFrame:
    """Anexa a coluna de competência, derivada da âncora configurada.

    Sob âncora de **encerramento**, um chamado ainda aberto não tem instante
    de âncora e portanto **não tem competência**: a coluna fica nula, e o
    chamado não pertence ao relatório de ciclo nenhum. É consequência
    declarada da escolha, documentada em "Competência" no GLOSSARY.md.
    """
    return df.withColumn(CYCLE_COLUMN, cycle_id(competence_timestamp(anchor_column)))


def with_partition_columns(df: DataFrame, anchor_column: str) -> DataFrame:
    """Anexa as colunas de partição do lakehouse, derivadas da mesma âncora.

    Partição e competência saem da mesma âncora de propósito: particionar por
    um instante e agregar por outro espalharia cada ciclo por várias partições.
    """
    anchor = competence_timestamp(anchor_column)
    year, month = PARTITION_COLUMNS
    return df.withColumn(year, F.year(anchor)).withColumn(month, F.month(anchor))
