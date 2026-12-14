"""Testes da âncora de competência configurável (issue #17).

A âncora decide a que ciclo um chamado pertence. Os testes abaixo verificam as
duas âncoras pelo comportamento observável — competência na silver, agregação
nas marts e particionamento — e a consequência que o adotante precisa
entender: sob âncora de encerramento, chamado aberto não tem competência.

Exercitados pelas seams públicas (limpeza da silver, construção da gold).
"""
from __future__ import annotations

import copy

import pytest

from servicedesk_pipeline import cycles
from servicedesk_pipeline.config import Settings
from servicedesk_pipeline.cycles import CycleAnchorError, resolve_anchor
from servicedesk_pipeline.transform_gold import build_gold
from servicedesk_pipeline.transform_silver import clean


def _with_anchor(settings: Settings, anchor: str | None) -> Settings:
    raw = copy.deepcopy(settings.raw)
    raw["cycle"] = {"anchor": anchor} if anchor is not None else {}
    return Settings(raw=raw)


def _row(**overrides) -> dict:
    base = {
        "ticket_id": "CH0", "opened_at": "2026-01-20T08:00:00",
        "closed_at": "2026-02-03T12:00:00", "channel": "Portal",
        "category": "Rede", "priority": "Alta", "technician_id": "T100",
        "technician_name": "Ana", "requester_id": "U1", "site": "SP",
        "status": "Resolvido", "first_response_minutes": 30,
        "resolution_minutes": 240, "satisfaction_score": 5, "reopened": False,
        "export_date": "2026-02-28T23:59:59", "_ingested_at": "2026-03-01T00:00:00",
    }
    base.update(overrides)
    return base


# --------------------------------------------------------------------------
# A âncora decide a competência
# --------------------------------------------------------------------------

def test_ancora_de_abertura_e_o_padrao(spark, settings):
    """Sem configuração de âncora, vale abertura — o comportamento histórico."""
    s = _with_anchor(settings, None)
    # abriu em janeiro, encerrou em fevereiro
    ch1 = clean(spark.createDataFrame([_row(ticket_id="CH1")]), s).collect()[0]
    assert ch1["cycle"] == "2026-01"


def test_ancora_de_encerramento_move_o_chamado_de_ciclo(spark, settings):
    """O mesmo chamado, a mesma data: só a âncora muda, e o relatório a que
    ele pertence muda junto."""
    rows = [_row(ticket_id="CH1")]  # abre 2026-01, encerra 2026-02

    por_abertura = clean(
        spark.createDataFrame(rows), _with_anchor(settings, "opened")
    ).collect()[0]
    por_encerramento = clean(
        spark.createDataFrame(rows), _with_anchor(settings, "closed")
    ).collect()[0]

    assert por_abertura["cycle"] == "2026-01"
    assert por_encerramento["cycle"] == "2026-02"


def test_particoes_saem_da_mesma_ancora_que_a_competencia(spark, settings):
    """Particionar por um instante e agregar por outro espalharia cada ciclo
    por várias partições."""
    rows = [_row(ticket_id="CH1")]
    ano, mes = cycles.PARTITION_COLUMNS

    por_encerramento = clean(
        spark.createDataFrame(rows), _with_anchor(settings, "closed")
    ).collect()[0]

    assert por_encerramento["cycle"] == "2026-02"
    assert por_encerramento[ano] == 2026
    assert por_encerramento[mes] == 2


# --------------------------------------------------------------------------
# A consequência: sob encerramento, aberto não tem competência
# --------------------------------------------------------------------------

def test_sob_encerramento_chamado_aberto_nao_tem_competencia(spark, settings):
    s = _with_anchor(settings, "closed")
    rows = [
        _row(ticket_id="CH1", status="Aberto", closed_at=None,
             resolution_minutes=None, satisfaction_score=None),
        _row(ticket_id="CH2"),  # resolvido, para o Spark inferir os tipos
    ]
    por_id = {r["ticket_id"]: r for r in clean(spark.createDataFrame(rows), s).collect()}

    assert por_id["CH1"]["cycle"] is None
    assert por_id["CH2"]["cycle"] == "2026-02"


def test_sob_abertura_chamado_aberto_tem_competencia(spark, settings):
    """O contraste que justifica `opened` ser o padrão: com ela o backlog é
    atribuível a um mês."""
    s = _with_anchor(settings, "opened")
    rows = [
        _row(ticket_id="CH1", status="Aberto", closed_at=None,
             resolution_minutes=None, satisfaction_score=None),
        _row(ticket_id="CH2"),
    ]
    por_id = {r["ticket_id"]: r for r in clean(spark.createDataFrame(rows), s).collect()}

    assert por_id["CH1"]["cycle"] == "2026-01"


def test_backlog_sem_competencia_nao_some_do_relatorio(spark, settings):
    """O backlog vira uma linha de competência nula na mart — visível, não
    omitida. Esconder relatório parcial em silêncio é o que o ADR 0001 evita."""
    s = _with_anchor(settings, "closed")
    rows = [
        _row(ticket_id="CH1", status="Aberto", closed_at=None,
             resolution_minutes=None, satisfaction_score=None),
        _row(ticket_id="CH2", status="Aberto", closed_at=None,
             resolution_minutes=None, satisfaction_score=None),
        _row(ticket_id="CH3"),
    ]
    kpi = build_gold(clean(spark.createDataFrame(rows), s))["mart_cycle_kpi"]
    por_ciclo = {r["cycle"]: r for r in kpi.collect()}

    assert None in por_ciclo, "a linha de competência nula precisa existir"
    assert por_ciclo[None]["total_tickets"] == 2
    assert por_ciclo[None]["backlog"] == 2
    assert por_ciclo["2026-02"]["total_tickets"] == 1


# --------------------------------------------------------------------------
# A âncora atravessa todas as marts de forma coerente
# --------------------------------------------------------------------------

def test_todas_as_marts_por_ciclo_acompanham_a_ancora(spark, settings):
    rows = [_row(ticket_id="CH1"), _row(ticket_id="CH2", technician_id="T101")]

    def ciclos_das_marts(anchor: str) -> dict[str, set]:
        models = build_gold(clean(spark.createDataFrame(rows), _with_anchor(settings, anchor)))
        return {
            nome: {r["cycle"] for r in models[nome].collect()}
            for nome in ("fact_tickets", "mart_cycle_kpi",
                         "mart_technician_productivity", "mart_category_sla")
        }

    por_abertura = ciclos_das_marts("opened")
    por_encerramento = ciclos_das_marts("closed")

    for nome, ciclos_ in por_abertura.items():
        assert ciclos_ == {"2026-01"}, nome
    for nome, ciclos_ in por_encerramento.items():
        assert ciclos_ == {"2026-02"}, nome


# --------------------------------------------------------------------------
# Configuração inválida
# --------------------------------------------------------------------------

def test_ancora_desconhecida_e_recusada_listando_as_aceitas():
    with pytest.raises(CycleAnchorError) as err:
        resolve_anchor("resolvido")
    assert "opened" in str(err.value) and "closed" in str(err.value)


def test_ancora_ausente_resolve_para_abertura():
    assert resolve_anchor(None) == "opened_at"


def test_ancora_aceita_variacao_de_caixa():
    assert resolve_anchor("CLOSED") == "closed_at"
