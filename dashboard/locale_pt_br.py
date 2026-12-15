"""Dicionário de locale do dashboard de exemplo — todo o texto de interface.

O núcleo do pipeline **não tem idioma**: ele fala códigos canônicos (`open`,
`resolved`) e nomes de coluna do contrato público em inglês (`age_hours`,
`breached_backlog`). "Aberto" e "Idade (h)" são apresentação, e apresentação
mora aqui.

Quem adota o projeto em outro idioma troca **este arquivo**, e só ele: não há
literal de interface no código do dashboard, e um teste garante isso
(`tests/test_dashboard_example.py`). Antes dos códigos canônicos (issue #6) os
rótulos de status moravam em `domain.py`, o que amarrava o vocabulário do
núcleo ao português.

Três dicionários, por natureza diferente:

  * `STATUS_LABELS` — rótulo dos códigos canônicos de status;
  * `PRIORITY_LABELS` — rótulo dos valores de prioridade (ver a nota lá embaixo:
    prioridade **não** tem código canônico, por decisão de projeto);
  * `COLUMN_LABELS` — cabeçalho das colunas do contrato público nas tabelas;
  * `TEXT` — o resto do texto da interface, por chave estável.
"""
from __future__ import annotations

from servicedesk_pipeline.domain import (
    STATUS_CANCELLED,
    STATUS_IN_PROGRESS,
    STATUS_OPEN,
    STATUS_RESOLVED,
)

# ---------------------------------------------------------------------------
# Valores de domínio
# ---------------------------------------------------------------------------

STATUS_LABELS: dict[str, str] = {
    STATUS_OPEN: "Aberto",
    STATUS_IN_PROGRESS: "Em Andamento",
    STATUS_RESOLVED: "Resolvido",
    STATUS_CANCELLED: "Cancelado",
}

# Prioridade NÃO tem código canônico, diferente de status — e isso é decisão de
# projeto, não esquecimento: o conjunto de prioridades é declarado pelo adotante
# na política de SLA (`sla_policy`), porque é ela que dá sentido a cada valor.
# Numa origem cujas prioridades já são texto em português, este mapa fica vazio
# e os valores passam direto. Numa que use códigos ("P1", "SEV2"), é aqui que
# eles ganham nome — sem tocar no núcleo.
PRIORITY_LABELS: dict[str, str] = {}

UNKNOWN = "—"


def status_label(code: str | None) -> str:
    """Rótulo de um código canônico de status.

    Código desconhecido volta como veio, em vez de virar "—": se um status
    inesperado chegou até o painel, o nome dele é a informação útil.
    """
    if code is None:
        return UNKNOWN
    return STATUS_LABELS.get(code, code)


def priority_label(value: str | None) -> str:
    """Rótulo de uma prioridade. Valor sem rótulo passa direto."""
    if value is None:
        return UNKNOWN
    return PRIORITY_LABELS.get(value, value)


# ---------------------------------------------------------------------------
# Colunas do contrato público (docs/contracts/fact-tickets.md)
# ---------------------------------------------------------------------------
# Só as colunas que este painel exibe. Uma coluna sem rótulo aqui aparece com o
# nome do contrato, que é melhor que esconder a coluna.

COLUMN_LABELS: dict[str, str] = {
    # fact_tickets
    "ticket_id": "Chamado",
    "opened_at": "Abertura",
    "status": "Status",
    "category": "Categoria",
    "priority": "Prioridade",
    "technician_name": "Técnico",
    "sla_hours": "SLA (h)",
    "age_hours": "Idade (h)",
    # marts núcleo
    "total_tickets": "Chamados",
    "resolved": "Resolvidos",
    "backlog": "Backlog",
    "breached_backlog": "Backlog estourado",
    "avg_resolution_hours": "Resolução média (h)",
    "pct_within_sla": "Dentro do SLA (%)",
    "pct_of_cycle_volume": "% do ciclo",
    "avg_satisfaction": "Satisfação média",
    "reopen_rate_pct": "Reabertura (%)",
    "rank_volume": "Posição (volume)",
    "rank_sla": "Posição (SLA)",
    "technician_id": "Matrícula",
    "moving_avg_7d": "Média móvel 7d",
    "opened_date": "Dia",
}


def column_labels(columns) -> dict[str, str]:
    """Mapa de renomeação para as colunas presentes, para exibição."""
    return {c: COLUMN_LABELS[c] for c in columns if c in COLUMN_LABELS}


# ---------------------------------------------------------------------------
# Texto da interface
# ---------------------------------------------------------------------------
# Chaves estáveis; o texto muda, a chave não. Os marcadores {assim} são
# preenchidos por `t(chave, **valores)`.

TEXT: dict[str, str] = {
    "page.title": "Service Desk — Painel",
    "app.title": "🛠️ Painel de Chamados — Service Desk",
    "app.caption": (
        "Relatório gerencial automatizado pelo pipeline lakehouse "
        "(bronze → silver → gold). Substitui a consolidação manual em planilhas."
    ),
    "app.example_banner": (
        "**Este painel é um exemplo, não um produto.** Ele existe para mostrar "
        "que o contrato público (`fact_tickets` e as marts núcleo) é suficiente "
        "para construir uma camada de consumo — e para você substituí-lo pelo "
        "seu. Não há promessa de estabilidade sobre ele: layout, gráficos e "
        "cortes vão divergir do gosto da sua operação, e devem mesmo."
    ),
    # barra lateral
    "sidebar.cycle": "Ciclo (mês de competência)",
    "sidebar.anchor_opened": (
        "Competência = mês de **abertura** do chamado. Chamados abertos no "
        "ciclo e resolvidos depois atualizam o relatório retroativamente."
    ),
    "sidebar.anchor_closed": (
        "Competência = mês de **encerramento** do chamado. Chamados ainda "
        "abertos não pertencem a ciclo nenhum — o backlog não é atribuível "
        "a um mês com esta âncora."
    ),
    "sidebar.postgres_down": "Postgres indisponível ({erro}); lendo arquivos gold.",
    # avisos
    "warn.no_cycle": (
        "**{total} chamado(s) sem competência** — ainda abertos, e a âncora "
        "configurada é o encerramento. Eles não entram em nenhum ciclo abaixo. "
        "Para ver o backlog por mês, use a âncora de abertura."
    ),
    "error.no_gold": (
        "Não foi possível carregar as tabelas gold. Rode o pipeline primeiro:\n\n"
        "`python -m servicedesk_pipeline.run_pipeline`\n\n"
        "Detalhe: {erro}"
    ),
    # indicadores
    "kpi.total": "Chamados",
    "kpi.backlog": "Backlog",
    "kpi.breached": "Backlog estourado",
    "kpi.breached.help": (
        "Chamados ainda abertos cuja idade já passou do SLA da prioridade — "
        "onde agir primeiro."
    ),
    "kpi.within_sla": "Dentro do SLA",
    "kpi.within_sla.help": (
        "Só chamados resolvidos; cancelados e abertos ficam fora do universo "
        "da métrica."
    ),
    "kpi.first_response": "1ª resposta no prazo",
    "kpi.first_response.help": (
        "Aderência ao prazo até o primeiro contato do técnico. Universo "
        "diferente do SLA de resolução: conta todo chamado com primeira "
        "resposta registrada, inclusive os ainda abertos. Vazio quando a "
        "política de SLA não declara esse prazo."
    ),
    "kpi.satisfaction": "Satisfação média",
    "kpi.satisfaction.value": "{valor:.2f}/5",
    "kpi.reopen_rate": "Taxa de reabertura",
    "kpi.percent": "{valor:.1f}%",
    # seções
    "section.evolution": "Evolução por ciclo",
    "section.daily_volume": "Volume diário em {ciclo} (média móvel 7d)",
    "section.category_sla": "Aderência a SLA por categoria — {ciclo}",
    "section.technicians": "Produtividade por técnico — {ciclo} (top 10)",
    "section.breached": "🔥 Backlog estourado — {ciclo}",
    "section.breached.empty": "Nenhum chamado aberto além do prazo neste ciclo. 🎉",
}


class MissingTextError(KeyError):
    """Chave de texto inexistente no dicionário de locale."""


def t(key: str, **valores) -> str:
    """Texto da interface pela chave.

    Chave inexistente levanta erro em vez de devolver a própria chave: um
    painel que mostra `section.breached` ao usuário final já é um defeito, e
    silenciá-lo só adia a descoberta.
    """
    try:
        texto = TEXT[key]
    except KeyError as exc:
        raise MissingTextError(
            f"Texto {key!r} não existe no dicionário de locale (locale_pt_br.py)."
        ) from exc
    return texto.format(**valores) if valores else texto
