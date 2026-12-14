"""Testes da severidade configurável no gate de qualidade (issue #8, ADR 0003).

O ADR 0003 estende o ADR 0001 sem revogá-lo, e a estrutura destes testes
reflete isso: o default continua parando o pipeline, e o que muda é existir uma
forma explícita e revisável de declarar divergência de modelo.

Exercitados pela seam existente do gate (`check_silver` + `assert_all`) e, para
os erros de configuração, pela carga — que é onde eles precisam aparecer.
"""
from __future__ import annotations

import copy

import pytest

from servicedesk_pipeline.config import Settings
from servicedesk_pipeline.quality_checks import (
    CHECK_CANCELLED_WITHOUT_RESOLUTION,
    CHECK_SATISFACTION_IN_RANGE,
    CHECK_STATUS_DOMAIN,
    CHECK_TICKET_ID_UNIQUE,
    COHERENCE_CHECKS,
    SEVERITY_FAIL,
    SEVERITY_OFF,
    SEVERITY_WARN,
    STRUCTURAL_CHECKS,
    DataQualityError,
    QualityConfigError,
    assert_all,
    check_silver,
    load_quality_config,
)
from servicedesk_pipeline.transform_silver import clean


def _with_quality(settings: Settings, quality: dict) -> Settings:
    raw = copy.deepcopy(settings.raw)
    raw["quality"] = quality
    return Settings(raw=raw)


def _row(**overrides) -> dict:
    base = {
        "ticket_id": "CH0", "opened_at": "2026-10-05T08:00:00",
        "closed_at": "2026-10-05T12:00:00", "channel": "Portal",
        "category": "Rede", "priority": "Alta", "technician_id": "T100",
        "technician_name": "Ana", "requester_id": "U1", "site": "SP",
        "status": "Resolvido", "first_response_minutes": 30,
        "resolution_minutes": 240, "satisfaction_score": 5, "reopened": False,
        "export_date": "2026-10-31T23:59:59", "_ingested_at": "2026-11-01T00:00:00",
    }
    base.update(overrides)
    return base


def _cancelado_com_duracao() -> list[dict]:
    """A divergência de modelo mais comum: a ferramenta grava duração mesmo em
    chamado cancelado. Reprovaria o adotante na primeira execução."""
    return [
        _row(ticket_id="CH1", status="Cancelado", resolution_minutes=240,
             satisfaction_score=None),
        _row(ticket_id="CH2"),
    ]


def _resultado(silver, settings, nome):
    return {r.name: r for r in check_silver(silver, settings)}.get(nome)


# --------------------------------------------------------------------------
# O default não mudou: o gate continua parando (ADR 0001)
# --------------------------------------------------------------------------

def test_default_de_toda_checagem_continua_fail(settings):
    cfg = settings.quality
    for check in (*STRUCTURAL_CHECKS, *COHERENCE_CHECKS):
        assert cfg.severity_of(check) == SEVERITY_FAIL, check


def test_sem_configuracao_divergencia_de_modelo_ainda_para_o_pipeline(spark, settings):
    silver = clean(spark.createDataFrame(_cancelado_com_duracao()), settings)
    with pytest.raises(DataQualityError) as err:
        assert_all(check_silver(silver, settings))
    assert CHECK_CANCELLED_WITHOUT_RESOLUTION in str(err.value)


# --------------------------------------------------------------------------
# Rebaixar para warn: reporta e segue
# --------------------------------------------------------------------------

def test_coerencia_rebaixada_para_warn_nao_para_o_pipeline(spark, settings):
    s = _with_quality(settings, {"severity": {CHECK_CANCELLED_WITHOUT_RESOLUTION: "warn"}})
    silver = clean(spark.createDataFrame(_cancelado_com_duracao()), s)
    resultados = check_silver(silver, s)

    # a checagem ainda ROda e ainda reprova — só não interrompe
    resultado = {r.name: r for r in resultados}[CHECK_CANCELLED_WITHOUT_RESOLUTION]
    assert resultado.passed is False
    assert resultado.severity == SEVERITY_WARN
    assert_all(resultados)  # não levanta


def test_checagem_desligada_nao_e_executada(spark, settings):
    s = _with_quality(settings, {"severity": {CHECK_CANCELLED_WITHOUT_RESOLUTION: "off"}})
    silver = clean(spark.createDataFrame(_cancelado_com_duracao()), s)
    nomes = {r.name for r in check_silver(silver, s)}

    assert CHECK_CANCELLED_WITHOUT_RESOLUTION not in nomes
    assert CHECK_TICKET_ID_UNIQUE in nomes  # as demais seguem rodando


def test_rebaixar_uma_checagem_nao_afrouxa_as_outras(spark, settings):
    """O rebaixamento é por checagem, não um modo global de tolerância."""
    s = _with_quality(settings, {"severity": {CHECK_CANCELLED_WITHOUT_RESOLUTION: "off"}})
    rows = _cancelado_com_duracao()
    rows.append(_row(ticket_id="CH3", status="Pendente"))  # status fora do domínio

    silver = clean(spark.createDataFrame(rows), s)
    with pytest.raises(DataQualityError) as err:
        assert_all(check_silver(silver, s))
    assert CHECK_STATUS_DOMAIN in str(err.value)


# --------------------------------------------------------------------------
# Invariantes estruturais não são negociáveis
# --------------------------------------------------------------------------

@pytest.mark.parametrize("level", ["warn", "off"])
@pytest.mark.parametrize("check", STRUCTURAL_CHECKS)
def test_invariante_estrutural_nao_pode_ser_rebaixado(check, level):
    with pytest.raises(QualityConfigError) as err:
        load_quality_config({"severity": {check: level}})
    assert check in str(err.value)
    assert "estrutural" in str(err.value)


@pytest.mark.parametrize("check", COHERENCE_CHECKS)
def test_coerencia_de_modelo_pode_ser_rebaixada(check):
    cfg = load_quality_config({"severity": {check: "warn"}})
    assert cfg.severity_of(check) == SEVERITY_WARN


# --------------------------------------------------------------------------
# Faixa de satisfação é configuração, não severidade
# --------------------------------------------------------------------------

def test_csat_de_0_a_10_passa_com_a_faixa_configurada(spark, settings):
    """A alternativa seria rebaixar a checagem, que é pior: a faixa continuaria
    sem ser verificada."""
    rows = [_row(ticket_id="CH1", satisfaction_score=9)]

    s_padrao = settings
    silver = clean(spark.createDataFrame(rows), s_padrao)
    assert _resultado(silver, s_padrao, CHECK_SATISFACTION_IN_RANGE).passed is False

    s_csat10 = _with_quality(settings, {"satisfaction": {"min": 0, "max": 10}})
    silver = clean(spark.createDataFrame(rows), s_csat10)
    assert _resultado(silver, s_csat10, CHECK_SATISFACTION_IN_RANGE).passed is True


def test_faixa_configurada_ainda_rejeita_fora_dela(spark, settings):
    s = _with_quality(settings, {"satisfaction": {"min": 0, "max": 10}})
    silver = clean(spark.createDataFrame([_row(ticket_id="CH1", satisfaction_score=11)]), s)
    resultado = _resultado(silver, s, CHECK_SATISFACTION_IN_RANGE)

    assert resultado.passed is False
    assert "0..10" in resultado.detail


def test_faixa_invertida_e_recusada():
    with pytest.raises(QualityConfigError) as err:
        load_quality_config({"satisfaction": {"min": 5, "max": 1}})
    assert "min" in str(err.value) and "max" in str(err.value)


# --------------------------------------------------------------------------
# Configuração inválida
# --------------------------------------------------------------------------

def test_checagem_desconhecida_e_recusada_listando_as_existentes():
    with pytest.raises(QualityConfigError) as err:
        load_quality_config({"severity": {"duracao_razoavel": "warn"}})
    assert "duracao_razoavel" in str(err.value)
    assert CHECK_CANCELLED_WITHOUT_RESOLUTION in str(err.value)


def test_severidade_invalida_e_recusada_listando_as_aceitas():
    with pytest.raises(QualityConfigError) as err:
        load_quality_config({"severity": {CHECK_CANCELLED_WITHOUT_RESOLUTION: "ignore"}})
    msg = str(err.value)
    assert "ignore" in msg
    for level in (SEVERITY_FAIL, SEVERITY_WARN, SEVERITY_OFF):
        assert level in msg


# --------------------------------------------------------------------------
# A saída do gate
# --------------------------------------------------------------------------

def test_saida_lista_nome_severidade_e_detalhe_inclusive_dos_avisos(spark, settings, capsys):
    s = _with_quality(settings, {"severity": {CHECK_CANCELLED_WITHOUT_RESOLUTION: "warn"}})
    silver = clean(spark.createDataFrame(_cancelado_com_duracao()), s)
    assert_all(check_silver(silver, s))

    saida = capsys.readouterr().out
    # o aviso aparece, com nome, severidade e detalhe
    assert CHECK_CANCELLED_WITHOUT_RESOLUTION in saida
    assert "(warn)" in saida
    assert "AVISO" in saida
    # e as que passaram também, com a severidade delas
    assert f"{CHECK_TICKET_ID_UNIQUE} (fail)" in saida
