"""Testes da política de SLA (ADR 0005).

Exercitados pelas seams públicas — a limpeza da silver e a construção da gold
— e não pelo módulo `sla` diretamente: o que importa é o prazo que chega ao
chamado e às marts, não como a cadeia de CASE é montada. As exceções são os
erros de configuração, que são testados na carga da política porque é lá que
eles precisam aparecer: antes de qualquer Spark.
"""
from __future__ import annotations

import copy

import pytest

from servicedesk_pipeline.config import Settings
from servicedesk_pipeline.quality_checks import check_silver
from servicedesk_pipeline.sla import SlaPolicyError, load_policy
from servicedesk_pipeline.transform_gold import build_gold
from servicedesk_pipeline.transform_silver import clean


def _with_policy(settings: Settings, policy: dict) -> Settings:
    """Settings com outra política, sem contaminar a fixture de sessão."""
    raw = copy.deepcopy(settings.raw)
    raw["sla_policy"] = policy
    return Settings(raw=raw)


def _row(**overrides) -> dict:
    base = {
        "ticket_id": "CH0", "opened_at": "2026-05-04T08:00:00",
        "closed_at": "2026-05-04T18:00:00", "channel": "Portal",
        "category": "Rede", "priority": "Alta", "technician_id": "T100",
        "technician_name": "Ana", "requester_id": "U1", "site": "SP",
        "status": "Resolvido", "first_response_minutes": 10,
        "resolution_minutes": 600, "satisfaction_score": 5, "reopened": False,
        "export_date": "2026-05-31T23:59:59", "_ingested_at": "2026-06-01T00:00:00",
    }
    base.update(overrides)
    return base


# --------------------------------------------------------------------------
# Chave composta
# --------------------------------------------------------------------------

def test_chave_prioridade_categoria_da_prazos_diferentes_na_mesma_prioridade(spark, settings):
    """O caso que o dicionário plano não sabia expressar: "Rede/Alta" e
    "Software/Alta" têm prazos distintos na mesma operação."""
    s = _with_policy(settings, {
        "key": "priority+category",
        "resolution": {
            "default_hours": 72,
            "rules": [
                {"priority": "Alta", "category": "Rede", "hours": 2},
                {"priority": "Alta", "category": "Software", "hours": 48},
            ],
        },
    })
    rows = [
        _row(ticket_id="CH1", category="Rede"),       # resolveu em 10h, prazo 2h
        _row(ticket_id="CH2", category="Software"),   # resolveu em 10h, prazo 48h
    ]
    por_id = {r["ticket_id"]: r for r in clean(spark.createDataFrame(rows), s).collect()}

    assert por_id["CH1"]["sla_hours"] == 2
    assert por_id["CH2"]["sla_hours"] == 48
    # mesma prioridade, mesma duração, resultados opostos — é todo o ponto
    assert por_id["CH1"]["within_sla"] is False
    assert por_id["CH2"]["within_sla"] is True


def test_chave_prioridade_site_reflete_contrato_por_unidade(spark, settings):
    s = _with_policy(settings, {
        "key": "priority+site",
        "resolution": {
            "default_hours": 72,
            "rules": [
                {"priority": "Alta", "site": "SP", "hours": 4},
                {"priority": "Alta", "site": "RJ", "hours": 24},
            ],
        },
    })
    rows = [_row(ticket_id="CH1", site="SP"), _row(ticket_id="CH2", site="RJ")]
    por_id = {r["ticket_id"]: r for r in clean(spark.createDataFrame(rows), s).collect()}

    assert por_id["CH1"]["sla_hours"] == 4
    assert por_id["CH2"]["sla_hours"] == 24


def test_chave_priority_preserva_o_comportamento_do_dicionario_plano(spark, settings):
    """A configuração do projeto usa `key: priority`; o prazo tem que sair
    igual ao que o dicionário plano produzia."""
    rows = [
        _row(ticket_id="CH1", priority="Crítica"),
        _row(ticket_id="CH2", priority="Alta"),
        _row(ticket_id="CH3", priority="Média"),
        _row(ticket_id="CH4", priority="Baixa"),
    ]
    por_id = {r["ticket_id"]: r for r in clean(spark.createDataFrame(rows), settings).collect()}

    assert por_id["CH1"]["sla_hours"] == 4
    assert por_id["CH2"]["sla_hours"] == 8
    assert por_id["CH3"]["sla_hours"] == 24
    assert por_id["CH4"]["sla_hours"] == 72


# --------------------------------------------------------------------------
# Fallback explícito
# --------------------------------------------------------------------------

def test_combinacao_nao_mapeada_cai_no_fallback_e_nunca_em_nulo(spark, settings):
    """O prazo nulo era o perigo do modelo antigo: tirava o chamado do
    universo da métrica sem ninguém perceber."""
    s = _with_policy(settings, {
        "key": "priority+category",
        "resolution": {
            "default_hours": 36,
            "rules": [{"priority": "Alta", "category": "Rede", "hours": 2}],
        },
    })
    # "Impressora" não está em regra nenhuma.
    rows = [_row(ticket_id="CH1", category="Impressora")]
    ch1 = clean(spark.createDataFrame(rows), s).collect()[0]

    assert ch1["sla_hours"] == 36
    assert ch1["within_sla"] is True  # 10h <= 36h — e não None


def test_prazo_nunca_e_nulo_qualquer_que_seja_a_linha(spark, settings):
    s = _with_policy(settings, {
        "key": "priority",
        "resolution": {"default_hours": 72, "rules": [{"priority": "Alta", "hours": 8}]},
    })
    rows = [
        _row(ticket_id="CH1", priority="Alta"),
        _row(ticket_id="CH2", priority="Urgentíssima"),  # fora do domínio
        _row(ticket_id="CH3", priority=None),
    ]
    df = clean(spark.createDataFrame(rows), s)
    assert df.filter(df.sla_hours.isNull()).count() == 0


# --------------------------------------------------------------------------
# Domínio de prioridade: a política é a fonte única, junto com o gate
# --------------------------------------------------------------------------

def test_gate_deriva_dominio_de_prioridade_da_politica(spark, settings):
    s = _with_policy(settings, {
        "key": "priority+category",
        "resolution": {
            "default_hours": 72,
            "rules": [
                {"priority": "P1", "category": "Rede", "hours": 2},
                {"priority": "P2", "category": "Rede", "hours": 8},
            ],
        },
    })
    # Com chave composta, a prioridade válida é o primeiro componente da chave.
    assert s.sla_policy.priorities == {"P1", "P2"}

    silver = clean(spark.createDataFrame([_row(ticket_id="CH1", priority="P1")]), s)
    resultados = {r.name: r for r in check_silver(silver, s)}
    assert resultados["dominio_prioridade"].passed is True

    silver_ruim = clean(spark.createDataFrame([_row(ticket_id="CH1", priority="Alta")]), s)
    resultados = {r.name: r for r in check_silver(silver_ruim, s)}
    assert resultados["dominio_prioridade"].passed is False


# --------------------------------------------------------------------------
# Propagação até a gold
# --------------------------------------------------------------------------

def test_backlog_estourado_usa_o_prazo_da_politica(spark, settings):
    """Backlog estourado é medido contra o prazo resolvido pela política, não
    contra a prioridade."""
    s = _with_policy(settings, {
        "key": "priority+category",
        "resolution": {
            "default_hours": 1000,
            "rules": [
                {"priority": "Alta", "category": "Rede", "hours": 2},
                {"priority": "Alta", "category": "Software", "hours": 500},
            ],
        },
    })
    # Dois abertos idênticos em idade (~240h até a data de referência),
    # separados só pela categoria.
    rows = [
        _row(ticket_id="CH1", category="Rede", status="Aberto",
             closed_at=None, resolution_minutes=None, satisfaction_score=None,
             opened_at="2026-05-21T23:59:59"),
        _row(ticket_id="CH2", category="Software", status="Aberto",
             closed_at=None, resolution_minutes=None, satisfaction_score=None,
             opened_at="2026-05-21T23:59:59"),
        # CH3 só existe para o Spark conseguir inferir o tipo das colunas que
        # os dois abertos deixam nulas; não entra em asserção nenhuma.
        _row(ticket_id="CH3", category="Rede"),
    ]
    fato = build_gold(clean(spark.createDataFrame(rows), s))["fact_tickets"]
    por_id = {r["ticket_id"]: r for r in fato.collect()}

    assert por_id["CH1"]["breached_backlog"] is True    # ~240h > 2h
    assert por_id["CH2"]["breached_backlog"] is False   # ~240h <= 500h


# --------------------------------------------------------------------------
# Erros de configuração: aparecem na carga, antes de qualquer Spark
# --------------------------------------------------------------------------

def test_chave_invalida_lista_as_aceitas():
    with pytest.raises(SlaPolicyError) as err:
        load_policy({"key": "category", "resolution": {"default_hours": 1, "rules": []}})
    assert "priority" in str(err.value)


def test_fallback_ausente_e_recusado_dizendo_o_porque():
    with pytest.raises(SlaPolicyError) as err:
        load_policy({"key": "priority", "resolution": {"rules": [{"priority": "Alta", "hours": 8}]}})
    assert "default_hours" in str(err.value)


def test_regra_que_nao_cobre_a_chave_e_recusada():
    with pytest.raises(SlaPolicyError) as err:
        load_policy({
            "key": "priority+category",
            "resolution": {"default_hours": 72, "rules": [{"priority": "Alta", "hours": 8}]},
        })
    assert "category" in str(err.value)


def test_regra_com_campo_fora_da_chave_e_recusada():
    with pytest.raises(SlaPolicyError) as err:
        load_policy({
            "key": "priority",
            "resolution": {
                "default_hours": 72,
                "rules": [{"priority": "Alta", "site": "SP", "hours": 8}],
            },
        })
    assert "site" in str(err.value)


def test_combinacao_repetida_e_recusada():
    with pytest.raises(SlaPolicyError) as err:
        load_policy({
            "key": "priority",
            "resolution": {
                "default_hours": 72,
                "rules": [{"priority": "Alta", "hours": 8}, {"priority": "Alta", "hours": 4}],
            },
        })
    assert "Alta" in str(err.value)
