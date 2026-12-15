"""O contrato público do lakehouse — declarado em código, não só em prosa.

`fact_tickets` é a interface pública do projeto (ADR 0006): o adotante escreve
SQL em cima dela, e qualquer refactor interno que mude uma coluna quebra esse
SQL. Antes disso nada era prometido como estável, então o adotante se apoiava
no que enxergasse e o projeto ficava refém de tudo.

Este módulo é a **fonte única** das duas metades que tornam isso real:

  * `tests/test_public_contract.py` compara o fato construído com o que está
    declarado aqui — é o que transforma intenção em garantia;
  * `docs/contracts/fact-tickets.md` documenta o mesmo conjunto, em inglês, e um
    teste verifica que os dois não divergiram.

Mudar qualquer coisa aqui é mudança de versão MAIOR. É deliberado que doer.
"""
from __future__ import annotations

# Documento que explica cada coluna. A mensagem de falha do teste aponta para cá.
CONTRACT_DOC = "docs/contracts/fact-tickets.md"

# As colunas de `fact_tickets` e seus tipos Spark, em `simpleString`.
# A ORDEM não é garantida (ver o documento): consumidores selecionam por nome.
FACT_TICKETS_SCHEMA: dict[str, str] = {
    # identidade e tempo
    "ticket_id": "string",
    "opened_at": "timestamp",
    "closed_at": "timestamp",
    "opened_date": "date",
    "cycle": "string",
    "reference_date": "timestamp",
    # atributos do chamado
    "channel": "string",
    "category": "string",
    "priority": "string",
    "technician_id": "string",
    "technician_name": "string",
    "site": "string",
    "status": "string",
    "reopened": "boolean",
    # primeira resposta
    "first_response_minutes": "int",
    "first_response_hours": "double",
    "first_response_sla_hours": "int",
    "within_first_response_sla": "boolean",
    # resolução
    "resolution_minutes": "int",
    "resolution_hours": "double",
    "sla_hours": "int",
    "within_sla": "boolean",
    # backlog (medido contra reference_date)
    "age_hours": "double",
    "breached_backlog": "boolean",
    # satisfação
    "satisfaction_score": "int",
}

# Marts núcleo: os nomes são garantidos, as COLUNAS delas não (ver o documento).
CORE_MARTS: tuple[str, ...] = (
    "mart_cycle_kpi",
    "mart_technician_productivity",
    "mart_category_sla",
    "mart_daily_volume",
)

# Colunas que existem na silver e NÃO fazem parte do contrato. Estão nomeadas
# aqui de propósito: sem dizer o que é detalhe interno, o adotante se apoia em
# tudo que enxerga. Mudam sem aviso.
INTERNAL_COLUMNS: tuple[str, ...] = (
    "_ingested_at",
    "_source",
    "_source_file",
    "cycle_year",
    "cycle_month",
    "export_date",
    "requester_id",
)
