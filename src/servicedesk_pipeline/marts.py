"""Marts adicionais declaradas pelo adotante — extensão, não substituição.

O catálogo de marts do núcleo é **fechado**, e isso é escolha (ADR 0006): a
opinião sobre quais são as métricas certas de Service Desk — backlog estourado
como o KPI mais acionável, SLA contado só sobre resolvidos, ranking dentro do
ciclo — é o valor do projeto. Abrir o catálogo a substituição jogaria fora
exatamente o que ele tem a oferecer.

Em troca, o adotante **estende**: declara marts próprias na configuração, cada
uma com um nome e um SQL escrito sobre `fact_tickets` e sobre as marts núcleo —
os nomes do contrato público (docs/contracts/fact-tickets.md). Elas rodam depois
do catálogo núcleo, no mesmo write da gold.

Por que este módulo valida nome tão de perto: o nome vira **caminho de tabela**
na gold e **nome de view temporária** no Spark. Um nome com barra ou ponto
escreveria fora do diretório pretendido; um nome que colide com mart núcleo
sobrescreveria silenciosamente a métrica que o projeto promete.
"""
from __future__ import annotations

import re
from typing import Any, NamedTuple

from .contract import CORE_MARTS

# Nomes que o adotante não pode usar: as marts núcleo (que ele estende, não
# substitui) e as views que o núcleo registra para que o SQL dele funcione.
RESERVED_NAMES: frozenset[str] = frozenset({"fact_tickets", "silver_tickets", *CORE_MARTS})

# O nome vira caminho de tabela e view temporária: nada de barra, ponto ou espaço.
NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")


class MartConfigError(ValueError):
    """Declaração inválida de mart adicional."""


class MartSqlError(RuntimeError):
    """O SQL de uma mart do adotante falhou. A mensagem começa pelo nome dela."""


class ExtraMart(NamedTuple):
    name: str
    sql: str


def load_extra_marts(raw: Any) -> tuple[ExtraMart, ...]:
    """Lê e valida `marts.extra`. Ausente ou vazio é o caso normal."""
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise MartConfigError(
            f"marts.extra deve ser uma lista de marts, e veio {type(raw).__name__}. "
            "Cada item precisa de 'name' e 'sql'."
        )

    marts: list[ExtraMart] = []
    vistos: set[str] = set()
    for i, item in enumerate(raw):
        onde = f"marts.extra[{i}]"
        if not isinstance(item, dict):
            raise MartConfigError(
                f"{onde} deve ser um mapa com 'name' e 'sql', e veio "
                f"{type(item).__name__}."
            )

        desconhecidas = sorted(set(item) - {"name", "sql"})
        if desconhecidas:
            raise MartConfigError(
                f"{onde}: chave(s) desconhecida(s) {desconhecidas}. Uma mart "
                "adicional tem exatamente 'name' e 'sql'."
            )

        name = item.get("name")
        if not isinstance(name, str) or not name.strip():
            raise MartConfigError(f"{onde}.name é obrigatório e precisa ser texto.")
        name = name.strip()

        if not NAME_PATTERN.match(name):
            raise MartConfigError(
                f"{onde}.name = {name!r} não é um nome de tabela válido. Use "
                "minúsculas, dígitos e '_', começando por letra — o nome vira "
                "caminho de tabela na gold e view temporária no Spark."
            )

        if name in RESERVED_NAMES:
            raise MartConfigError(
                f"{onde}.name = {name!r} é um nome reservado do núcleo e não pode "
                "ser redefinido. As marts núcleo são estendidas, não substituídas "
                f"(ADR 0006); os nomes delas são contrato público. Reservados: "
                f"{', '.join(sorted(RESERVED_NAMES))}."
            )

        if name in vistos:
            raise MartConfigError(
                f"{onde}.name = {name!r} está declarado mais de uma vez. A segunda "
                "sobrescreveria a primeira em silêncio."
            )
        vistos.add(name)

        sql = item.get("sql")
        if not isinstance(sql, str) or not sql.strip():
            raise MartConfigError(
                f"{onde}.sql é obrigatório e precisa ser uma consulta não vazia."
            )

        marts.append(ExtraMart(name=name, sql=sql.strip()))

    return tuple(marts)
