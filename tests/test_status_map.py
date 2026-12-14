"""Testes dos códigos canônicos de status e do mapa da origem (issue #6).

O critério de pronto do ticket é uma frase: *uma origem que escreve status em
inglês roda o pipeline inteiro mudando só configuração*. O teste central deste
arquivo é exatamente isso, e os demais cercam as bordas — valor não mapeado,
mapa incompleto, código de destino inexistente.

Exercitados pelas seams públicas (limpeza da silver, gate, construção da gold).
"""
from __future__ import annotations

import copy

import pytest

from servicedesk_pipeline.config import Settings
from servicedesk_pipeline.domain import STATUS_DOMAIN, StatusMapError, load_status_map
from servicedesk_pipeline.quality_checks import check_silver
from servicedesk_pipeline.transform_gold import build_gold
from servicedesk_pipeline.transform_silver import clean

MAPA_PT_BR = {
    "Aberto": "open",
    "Em Andamento": "in_progress",
    "Resolvido": "resolved",
    "Cancelado": "cancelled",
}
MAPA_EN = {
    "Open": "open",
    "Working": "in_progress",
    "Closed": "resolved",
    "Voided": "cancelled",
}


def _with_status_map(settings: Settings, status_map: dict) -> Settings:
    raw = copy.deepcopy(settings.raw)
    raw["status_map"] = status_map
    return Settings(raw=raw)


def _row(**overrides) -> dict:
    base = {
        "ticket_id": "CH0", "opened_at": "2026-09-07T08:00:00",
        "closed_at": "2026-09-07T12:00:00", "channel": "Portal",
        "category": "Rede", "priority": "Alta", "technician_id": "T100",
        "technician_name": "Ana", "requester_id": "U1", "site": "SP",
        "status": "Resolvido", "first_response_minutes": 30,
        "resolution_minutes": 240, "satisfaction_score": 5, "reopened": False,
        "export_date": "2026-09-30T23:59:59", "_ingested_at": "2026-10-01T00:00:00",
    }
    base.update(overrides)
    return base


def _quatro_estados(abertos: str, andamento: str, resolvido: str, cancelado: str) -> list[dict]:
    """Um chamado em cada estado, escrito no vocabulário da origem."""
    return [
        _row(ticket_id="CH1", status=abertos, closed_at=None,
             resolution_minutes=None, satisfaction_score=None),
        _row(ticket_id="CH2", status=andamento, closed_at=None,
             resolution_minutes=None, satisfaction_score=None),
        _row(ticket_id="CH3", status=resolvido),
        _row(ticket_id="CH4", status=cancelado, resolution_minutes=None,
             satisfaction_score=None),
    ]


# --------------------------------------------------------------------------
# O critério de pronto do ticket
# --------------------------------------------------------------------------

def test_origem_em_ingles_roda_o_pipeline_mudando_so_a_configuracao(spark, settings):
    """Nenhuma linha de código muda: só o mapa. É a prova de que a tradução
    está na fronteira certa."""
    s_pt = _with_status_map(settings, MAPA_PT_BR)
    s_en = _with_status_map(settings, MAPA_EN)

    silver_pt = clean(
        spark.createDataFrame(_quatro_estados("Aberto", "Em Andamento", "Resolvido", "Cancelado")),
        s_pt,
    )
    silver_en = clean(
        spark.createDataFrame(_quatro_estados("Open", "Working", "Closed", "Voided")),
        s_en,
    )

    por_id_pt = {r["ticket_id"]: r["status"] for r in silver_pt.collect()}
    por_id_en = {r["ticket_id"]: r["status"] for r in silver_en.collect()}
    assert por_id_pt == por_id_en == {
        "CH1": "open", "CH2": "in_progress", "CH3": "resolved", "CH4": "cancelled",
    }

    # E o relatório sai idêntico, não só a silver.
    def kpi(silver):
        linha = build_gold(silver)["mart_cycle_kpi"].collect()[0]
        return (linha["total_tickets"], linha["resolved"], linha["cancelled"], linha["backlog"])

    assert kpi(silver_pt) == kpi(silver_en) == (4, 1, 1, 2)


def test_gate_aprova_os_dois_vocabularios_de_origem(spark, settings):
    for mapa, estados in (
        (MAPA_PT_BR, ("Aberto", "Em Andamento", "Resolvido", "Cancelado")),
        (MAPA_EN, ("Open", "Working", "Closed", "Voided")),
    ):
        s = _with_status_map(settings, mapa)
        silver = clean(spark.createDataFrame(_quatro_estados(*estados)), s)
        resultados = {r.name: r for r in check_silver(silver, s)}
        assert resultados["dominio_status"].passed is True, mapa


# --------------------------------------------------------------------------
# A bronze preserva; a silver traduz
# --------------------------------------------------------------------------

def test_traducao_acontece_na_silver_e_nao_antes(spark, settings):
    """A entrada mantém o valor da origem; só a saída fala canônico. É o que
    garante que trocar o mapa não reescreve a história do que chegou (ADR 0002)."""
    s = _with_status_map(settings, MAPA_PT_BR)
    bronze = spark.createDataFrame([_row(ticket_id="CH1", status="Resolvido")])

    assert bronze.collect()[0]["status"] == "Resolvido"
    assert clean(bronze, s).collect()[0]["status"] == "resolved"


# --------------------------------------------------------------------------
# Valor não mapeado: passa adiante para o gate reclamar pelo nome
# --------------------------------------------------------------------------

def test_status_nao_mapeado_passa_adiante_e_o_gate_o_nomeia(spark, settings):
    """Traduzir para nulo esconderia a causa e transformaria um problema de
    configuração num mistério."""
    s = _with_status_map(settings, MAPA_PT_BR)
    rows = _quatro_estados("Aberto", "Em Andamento", "Resolvido", "Cancelado")
    rows.append(_row(ticket_id="CH5", status="Pendente"))

    silver = clean(spark.createDataFrame(rows), s)
    por_id = {r["ticket_id"]: r["status"] for r in silver.collect()}
    assert por_id["CH5"] == "Pendente"  # não virou nulo

    resultado = {r.name: r for r in check_silver(silver, s)}["dominio_status"]
    assert resultado.passed is False
    assert "Pendente" in resultado.detail


# --------------------------------------------------------------------------
# As marts classificam os códigos canônicos
# --------------------------------------------------------------------------

def test_marts_classificam_cada_codigo_canonico(spark, settings):
    """Prende os literais de status do SQL da gold ao domínio: se um código
    canônico mudar sem o SQL acompanhar, a contagem quebra aqui."""
    s = _with_status_map(settings, MAPA_PT_BR)
    silver = clean(
        spark.createDataFrame(_quatro_estados("Aberto", "Em Andamento", "Resolvido", "Cancelado")),
        s,
    )
    linha = build_gold(silver)["mart_cycle_kpi"].collect()[0]

    assert linha["total_tickets"] == 4
    assert linha["resolved"] == 1
    assert linha["cancelled"] == 1
    assert linha["backlog"] == 2  # open + in_progress


# --------------------------------------------------------------------------
# Configuração inválida
# --------------------------------------------------------------------------

def test_codigo_de_destino_inexistente_e_recusado():
    """Um typo como `resolve` viraria um status fora do domínio, reprovado
    pelo gate muito depois e sem dizer a causa."""
    with pytest.raises(StatusMapError) as err:
        load_status_map({**MAPA_PT_BR, "Resolvido": "resolve"})
    assert "resolve" in str(err.value)
    assert "resolved" in str(err.value)


def test_mapa_que_nao_cobre_todos_os_codigos_e_recusado():
    with pytest.raises(StatusMapError) as err:
        load_status_map({"Aberto": "open", "Resolvido": "resolved"})
    msg = str(err.value)
    assert "in_progress" in msg and "cancelled" in msg


def test_mapa_ausente_e_recusado_listando_os_codigos():
    with pytest.raises(StatusMapError) as err:
        load_status_map(None)
    for code in STATUS_DOMAIN:
        assert code in str(err.value)


def test_mapa_aceita_varios_valores_de_origem_para_o_mesmo_codigo(spark, settings):
    """Origens que distinguem "Resolvido" de "Fechado" sem distinguir o
    conceito colapsam os dois no mesmo código."""
    s = _with_status_map(settings, {**MAPA_PT_BR, "Fechado": "resolved"})
    rows = [
        _row(ticket_id="CH1", status="Resolvido"),
        _row(ticket_id="CH2", status="Fechado"),
    ]
    por_id = {r["ticket_id"]: r["status"] for r in clean(spark.createDataFrame(rows), s).collect()}
    assert por_id == {"CH1": "resolved", "CH2": "resolved"}
