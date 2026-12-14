"""Vocabulário canônico do domínio de chamados (ver GLOSSARY.md).

Os valores de domínio deste pipeline são **códigos canônicos**: valores
neutros e estáveis com que o núcleo nomeia um conceito, independentes de como
qualquer origem o escreva. Uma origem que grava "Resolvido", outra que grava
"Closed" e outra que grava "3" descrevem o mesmo estado; o núcleo conhece só
``resolved``.

A tradução dos valores da origem para os códigos canônicos é **configuração**
(o mapa ``status_map``), não código, e acontece na **silver**. A bronze
preserva o que veio da origem, porque é ela que torna o dado auditável: trocar
o mapa não pode reescrever a história do que chegou.

Rótulos de exibição não moram aqui. "Aberto" e "Resolvido" são apresentação,
e vivem no dicionário de locale do dashboard — o domínio não tem idioma.
"""
from __future__ import annotations

from typing import Any, Mapping

from pyspark.sql import Column
from pyspark.sql import functions as F

# Ciclo de vida do chamado, em códigos canônicos. "Reaberto" NÃO é status:
# reabertura é uma flag cumulativa (`reopened`) — uma vez reaberto, o chamado
# conta como reaberto para sempre, mesmo que volte a ser resolvido
# (ver GLOSSARY.md).
STATUS_OPEN = "open"
STATUS_IN_PROGRESS = "in_progress"
STATUS_RESOLVED = "resolved"
STATUS_CANCELLED = "cancelled"

OPEN_STATUSES = (STATUS_OPEN, STATUS_IN_PROGRESS)
STATUS_DOMAIN = (*OPEN_STATUSES, STATUS_RESOLVED, STATUS_CANCELLED)


class StatusMapError(ValueError):
    """Mapa de status da origem inválido na configuração."""


def load_status_map(raw: Mapping[str, Any] | None) -> dict[str, str]:
    """Lê o mapa origem → código canônico e valida os códigos de destino.

    Um código de destino desconhecido é erro de configuração, não um status
    novo: o domínio do ciclo de vida é fechado por decisão de projeto, e um
    typo como ``resolve`` viraria silenciosamente um status fora do domínio,
    reprovado pelo gate muito depois e sem dizer a causa.
    """
    if not raw:
        raise StatusMapError(
            "status_map ausente na configuração. O pipeline precisa saber como "
            "traduzir os status da sua origem para os códigos canônicos "
            f"({', '.join(STATUS_DOMAIN)})."
        )
    mapped: dict[str, str] = {}
    for source_value, canonical in raw.items():
        if canonical not in STATUS_DOMAIN:
            raise StatusMapError(
                f"status_map[{source_value!r}] = {canonical!r} não é um código canônico. "
                f"Aceitos: {', '.join(STATUS_DOMAIN)}."
            )
        mapped[str(source_value)] = canonical

    faltando = set(STATUS_DOMAIN) - set(mapped.values())
    if faltando:
        raise StatusMapError(
            f"status_map não cobre os códigos canônicos: {', '.join(sorted(faltando))}. "
            "Toda a lógica do relatório (backlog, universo do SLA, cancelados fora das "
            "métricas) depende dos quatro estados existirem."
        )
    return mapped


def canonical_status_expr(status_map: Mapping[str, str], column: str = "status") -> Column:
    """Expressão Spark que traduz o status da origem para o código canônico.

    Valor não mapeado **passa adiante como veio**, em vez de virar nulo. É de
    propósito: quem reclama de status desconhecido é o gate de qualidade, que
    então consegue dizer qual valor apareceu. Traduzir para nulo esconderia a
    causa e transformaria um problema de configuração num mistério.
    """
    col = F.col(column)
    chain: Column | None = None
    for source_value, canonical in status_map.items():
        cond = col == F.lit(source_value)
        chain = (
            F.when(cond, F.lit(canonical))
            if chain is None
            else chain.when(cond, F.lit(canonical))
        )
    return chain.otherwise(col) if chain is not None else col
