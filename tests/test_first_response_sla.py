"""Testes do SLA de primeira resposta (issue #19).

O que distingue estes testes dos de SLA de resolução é o **universo**: a
aderência de primeira resposta não exige chamado resolvido, porque o primeiro
contato acontece com o chamado ainda aberto. É a asserção que mais importa
aqui, e a que estaria errada se alguém copiasse a semântica de ``within_sla``.

Exercitados pelas seams públicas — limpeza da silver e construção da gold.
"""
from __future__ import annotations

import copy

from servicedesk_pipeline.config import Settings
from servicedesk_pipeline.transform_gold import build_gold
from servicedesk_pipeline.transform_silver import clean


def _with_policy(settings: Settings, policy: dict) -> Settings:
    raw = copy.deepcopy(settings.raw)
    raw["sla_policy"] = policy
    return Settings(raw=raw)


def _policy(first_response: dict | None = None) -> dict:
    policy = {
        "key": "priority",
        "resolution": {
            "default_hours": 72,
            "rules": [{"priority": "Alta", "hours": 8}, {"priority": "Crítica", "hours": 4}],
        },
    }
    if first_response is not None:
        policy["first_response"] = first_response
    return policy


_FR_RULES = {
    "default_hours": 8,
    "rules": [{"priority": "Alta", "hours": 2}, {"priority": "Crítica", "hours": 1}],
}


def _row(**overrides) -> dict:
    base = {
        "ticket_id": "CH0", "opened_at": "2026-07-06T08:00:00",
        "closed_at": "2026-07-06T12:00:00", "channel": "Portal",
        "category": "Rede", "priority": "Alta", "technician_id": "T100",
        "technician_name": "Ana", "requester_id": "U1", "site": "SP",
        "status": "Resolvido", "first_response_minutes": 30,
        "resolution_minutes": 240, "satisfaction_score": 5, "reopened": False,
        "export_date": "2026-07-31T23:59:59", "_ingested_at": "2026-08-01T00:00:00",
    }
    base.update(overrides)
    return base


# --------------------------------------------------------------------------
# Prazo próprio, independente do de resolução
# --------------------------------------------------------------------------

def test_prazo_de_primeira_resposta_e_independente_do_de_resolucao(spark, settings):
    s = _with_policy(settings, _policy(_FR_RULES))
    rows = [_row(ticket_id="CH1", priority="Alta"), _row(ticket_id="CH2", priority="Crítica")]
    por_id = {r["ticket_id"]: r for r in clean(spark.createDataFrame(rows), s).collect()}

    assert por_id["CH1"]["sla_hours"] == 8
    assert por_id["CH1"]["first_response_sla_hours"] == 2
    assert por_id["CH2"]["sla_hours"] == 4
    assert por_id["CH2"]["first_response_sla_hours"] == 1


def test_chamado_pode_cumprir_um_prazo_e_descumprir_o_outro(spark, settings):
    """O caso que justifica medir os dois: atendimento rápido, solução lenta."""
    s = _with_policy(settings, _policy(_FR_RULES))
    rows = [
        # atendeu em 30min (<= 2h) mas resolveu em 20h (> 8h)
        _row(ticket_id="CH1", first_response_minutes=30, resolution_minutes=1200,
             closed_at="2026-07-07T04:00:00"),
        # demorou 5h para o primeiro contato (> 2h) e resolveu em 6h (<= 8h)
        _row(ticket_id="CH2", first_response_minutes=300, resolution_minutes=360,
             closed_at="2026-07-06T14:00:00"),
    ]
    por_id = {r["ticket_id"]: r for r in clean(spark.createDataFrame(rows), s).collect()}

    assert por_id["CH1"]["within_first_response_sla"] is True
    assert por_id["CH1"]["within_sla"] is False
    assert por_id["CH2"]["within_first_response_sla"] is False
    assert por_id["CH2"]["within_sla"] is True


# --------------------------------------------------------------------------
# O universo: tem primeira resposta registrada, NÃO "está resolvido"
# --------------------------------------------------------------------------

def test_chamado_aberto_com_primeira_resposta_entra_no_universo(spark, settings):
    """A diferença de semântica que mais importa. Um chamado ainda aberto que
    foi atendido em 30min CUMPRIU o prazo de primeira resposta — copiar o
    universo de `within_sla` o deixaria nulo e perderia o indicador."""
    s = _with_policy(settings, _policy(_FR_RULES))
    rows = [
        _row(ticket_id="CH1", status="Aberto", closed_at=None,
             resolution_minutes=None, satisfaction_score=None,
             first_response_minutes=30),
        _row(ticket_id="CH2", status="Em Andamento", closed_at=None,
             resolution_minutes=None, satisfaction_score=None,
             first_response_minutes=300),
        _row(ticket_id="CH3"),  # resolvido, só para o Spark inferir os tipos
    ]
    por_id = {r["ticket_id"]: r for r in clean(spark.createDataFrame(rows), s).collect()}

    # aberto, sem resolução — e ainda assim dentro/fora do prazo de 1ª resposta
    assert por_id["CH1"]["within_sla"] is None
    assert por_id["CH1"]["within_first_response_sla"] is True
    assert por_id["CH2"]["within_sla"] is None
    assert por_id["CH2"]["within_first_response_sla"] is False


def test_chamado_sem_primeira_resposta_fica_fora_do_universo(spark, settings):
    """Ausência de dado não é descumprimento."""
    s = _with_policy(settings, _policy(_FR_RULES))
    rows = [
        _row(ticket_id="CH1", first_response_minutes=None),
        _row(ticket_id="CH2", first_response_minutes=30),
    ]
    por_id = {r["ticket_id"]: r for r in clean(spark.createDataFrame(rows), s).collect()}

    assert por_id["CH1"]["within_first_response_sla"] is None
    assert por_id["CH2"]["within_first_response_sla"] is True


def test_cancelado_com_primeira_resposta_conta(spark, settings):
    """Cancelado sai das métricas de resolução, mas se houve primeiro contato
    ele aconteceu — e o prazo dele valia."""
    s = _with_policy(settings, _policy(_FR_RULES))
    rows = [
        _row(ticket_id="CH1", status="Cancelado", resolution_minutes=None,
             satisfaction_score=None, first_response_minutes=30),
        _row(ticket_id="CH2"),  # resolvido, para inferência de tipos
    ]
    por_id = {r["ticket_id"]: r for r in clean(spark.createDataFrame(rows), s).collect()}

    assert por_id["CH1"]["within_sla"] is None
    assert por_id["CH1"]["within_first_response_sla"] is True


# --------------------------------------------------------------------------
# Política sem prazo de primeira resposta: a métrica some, nada quebra
# --------------------------------------------------------------------------

def test_politica_sem_primeira_resposta_deixa_a_flag_nula(spark, settings):
    s = _with_policy(settings, _policy(None))
    rows = [_row(ticket_id="CH1", first_response_minutes=30)]
    ch1 = clean(spark.createDataFrame(rows), s).collect()[0]

    assert ch1["first_response_sla_hours"] is None
    assert ch1["within_first_response_sla"] is None
    # o prazo de resolução segue intacto
    assert ch1["sla_hours"] == 8


def test_politica_sem_primeira_resposta_deixa_o_kpi_nulo_sem_quebrar_a_gold(spark, settings):
    s = _with_policy(settings, _policy(None))
    rows = [_row(ticket_id="CH1"), _row(ticket_id="CH2", priority="Crítica")]
    kpi = build_gold(clean(spark.createDataFrame(rows), s))["mart_cycle_kpi"]
    linha = kpi.collect()[0]

    assert linha["pct_within_first_response_sla"] is None
    assert linha["pct_within_sla"] is not None  # o resto do relatório continua


# --------------------------------------------------------------------------
# KPI do ciclo
# --------------------------------------------------------------------------

def test_kpi_do_ciclo_expoe_aderencia_de_primeira_resposta(spark, settings):
    s = _with_policy(settings, _policy(_FR_RULES))
    rows = [
        # 3 no prazo, 1 fora -> 75.0%
        _row(ticket_id="CH1", first_response_minutes=30),
        _row(ticket_id="CH2", first_response_minutes=60),
        _row(ticket_id="CH3", first_response_minutes=120),   # 2h <= 2h, na borda
        _row(ticket_id="CH4", first_response_minutes=300),   # 5h > 2h
    ]
    kpi = build_gold(clean(spark.createDataFrame(rows), s))["mart_cycle_kpi"]
    linha = {r["cycle"]: r for r in kpi.collect()}["2026-07"]

    assert abs(float(linha["pct_within_first_response_sla"]) - 75.0) < 0.1


def test_chamado_sem_primeira_resposta_nao_entra_no_denominador_do_kpi(spark, settings):
    """Um `ELSE 0` contaria ausência de dado como descumprimento e derrubaria
    o indicador de 100% para 50%."""
    s = _with_policy(settings, _policy(_FR_RULES))
    rows = [
        _row(ticket_id="CH1", first_response_minutes=30),    # no prazo
        _row(ticket_id="CH2", first_response_minutes=None),  # fora do universo
    ]
    kpi = build_gold(clean(spark.createDataFrame(rows), s))["mart_cycle_kpi"]
    linha = kpi.collect()[0]

    assert abs(float(linha["pct_within_first_response_sla"]) - 100.0) < 0.1


def test_fato_carrega_as_colunas_de_primeira_resposta(spark, settings):
    s = _with_policy(settings, _policy(_FR_RULES))
    fato = build_gold(clean(spark.createDataFrame([_row(ticket_id="CH1")]), s))["fact_tickets"]

    assert {
        "first_response_minutes",
        "first_response_hours",
        "first_response_sla_hours",
        "within_first_response_sla",
    } <= set(fato.columns)
    ch1 = fato.collect()[0]
    assert ch1["first_response_hours"] == 0.5  # 30 min
