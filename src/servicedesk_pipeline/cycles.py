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
chamado decide o ciclo dele — tem aqui o seu único ponto de decisão.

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
CYCLE_COLUMN = "competencia"

# Colunas de partição da silver, derivadas do instante de competência.
PARTITION_COLUMNS = ("opened_year", "opened_month")

# Instante do chamado que decide a sua competência. Hoje é sempre a abertura
# — o default do domínio (ver "Competência" no GLOSSARY.md). Está isolado
# aqui porque torná-lo configurável (abertura | encerramento) é o escopo da
# issue #17, e o ponto de mudança passa a ser esta função e mais nada.
_COMPETENCE_TIMESTAMP = "opened_at"


def competence_timestamp() -> Column:
    """O instante do chamado que decide a que ciclo ele pertence."""
    return F.col(_COMPETENCE_TIMESTAMP)


def cycle_id(timestamp: Column | str) -> Column:
    """O ``cycle_id`` ("YYYY-MM") do ciclo a que um instante pertence.

    Serve tanto para a competência de um chamado quanto para o ciclo de um
    export — são perguntas diferentes sobre instantes diferentes, mas o
    conceito de ciclo é o mesmo, e é por isso que o formato mora num lugar só.
    """
    return F.date_format(timestamp, CYCLE_FORMAT)


def with_competence(df: DataFrame) -> DataFrame:
    """Anexa a coluna de competência, derivada da âncora do domínio."""
    return df.withColumn(CYCLE_COLUMN, cycle_id(competence_timestamp()))


def with_partition_columns(df: DataFrame) -> DataFrame:
    """Anexa as colunas de partição do lakehouse, derivadas da mesma âncora.

    Partição e competência saem da mesma âncora de propósito: particionar por
    um instante e agregar por outro espalharia cada ciclo por várias partições.
    """
    anchor = competence_timestamp()
    year, month = PARTITION_COLUMNS
    return df.withColumn(year, F.year(anchor)).withColumn(month, F.month(anchor))
