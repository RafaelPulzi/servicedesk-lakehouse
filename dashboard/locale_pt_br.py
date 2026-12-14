"""Rótulos de exibição em pt-BR.

O domínio do pipeline não tem idioma: ele fala **códigos canônicos**
(``open``, ``in_progress``, ``resolved``, ``cancelled``). "Aberto" e
"Resolvido" são apresentação, e apresentação mora aqui — no dashboard, que é
exemplo e não produto.

Quem adota o projeto em outro idioma troca este arquivo, sem caçar strings no
código do núcleo. Antes dos códigos canônicos (issue #6) esses rótulos moravam
em ``domain.py``, o que amarrava o vocabulário do núcleo ao português.
"""
from __future__ import annotations

from servicedesk_pipeline.domain import (
    STATUS_CANCELLED,
    STATUS_IN_PROGRESS,
    STATUS_OPEN,
    STATUS_RESOLVED,
)

STATUS_LABELS: dict[str, str] = {
    STATUS_OPEN: "Aberto",
    STATUS_IN_PROGRESS: "Em Andamento",
    STATUS_RESOLVED: "Resolvido",
    STATUS_CANCELLED: "Cancelado",
}


def status_label(code: str | None) -> str:
    """Rótulo de um código canônico de status.

    Código desconhecido volta como veio, em vez de virar "—": se um status
    inesperado chegou até o painel, o nome dele é a informação útil.
    """
    if code is None:
        return "—"
    return STATUS_LABELS.get(code, code)
