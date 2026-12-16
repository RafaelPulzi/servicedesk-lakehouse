"""Reconstrução de edição exige origem `full_export` (issue #21, ADR 0004).

Este é o **primeiro caso** de "funcionalidade exige capacidade", e o padrão que
os próximos vão seguir. O que se testa aqui não é a reconstrução — ela já tem
testes — mas a **recusa**: que ela acontece, que acontece antes de qualquer IO,
que diz o porquê, e que é distinguível de ciclo inexistente.

A recusa importa porque a alternativa é pior que não ter a funcionalidade. Sobre
origem incremental o corte por data de referência produziria uma edição
plausível e errada, e ninguém notaria — não há erro a observar, só um número
diferente num relatório que o adotante não tem como conferir.
"""
from __future__ import annotations

import copy

import pytest

from servicedesk_pipeline.adapters import (
    CAPABILITY_FULL_EXPORT,
    CAPABILITY_INCREMENTAL,
    AdapterCapabilityError,
    SourceAdapter,
)
from servicedesk_pipeline.config import Settings, load_settings
from servicedesk_pipeline.contract import CORE_MARTS
from servicedesk_pipeline.reconstruct import CicloSemExportError, reconstruct_edition

INCREMENTAL_PATH = "tests.test_reconstruct_capability:AdaptadorIncremental"
FULL_PATH = "tests.test_reconstruct_capability:AdaptadorCompleto"


class AdaptadorIncremental(SourceAdapter):
    """Origem que entrega só o que mudou — uma API de Service Desk típica."""

    capability = CAPABILITY_INCREMENTAL

    def fetch_exports(self, spark, settings):  # pragma: no cover - nunca chamado
        raise AssertionError("A recusa tem que vir antes de qualquer leitura.")


class AdaptadorCompleto(SourceAdapter):
    capability = CAPABILITY_FULL_EXPORT

    def fetch_exports(self, spark, settings):  # pragma: no cover
        return iter(())


class BronzeQueAcusaLeitura:
    """Qualquer toque nesta bronze é um IO que não deveria ter acontecido."""

    def __getattr__(self, nome):
        raise AssertionError(
            f"A reconstrução tocou a bronze ({nome}) antes de recusar a origem."
        )


def _com_adaptador(path: str) -> Settings:
    raw = copy.deepcopy(load_settings().raw)
    raw["source"] = {"adapter": path, "options": {}}
    return Settings(raw=raw)


# --------------------------------------------------------------------------
# A recusa
# --------------------------------------------------------------------------

def test_origem_incremental_e_recusada():
    with pytest.raises(AdapterCapabilityError):
        reconstruct_edition(BronzeQueAcusaLeitura(), "2026-01", _com_adaptador(INCREMENTAL_PATH))


def test_a_recusa_acontece_antes_de_qualquer_leitura_da_bronze():
    """A bronze de teste levanta em qualquer acesso: se a recusa viesse depois
    do primeiro `collect`, o erro seria outro."""
    with pytest.raises(AdapterCapabilityError):
        reconstruct_edition(BronzeQueAcusaLeitura(), "2026-01", _com_adaptador(INCREMENTAL_PATH))


def test_a_mensagem_nomeia_exigida_declarada_adaptador_e_razao():
    with pytest.raises(AdapterCapabilityError) as err:
        reconstruct_edition(BronzeQueAcusaLeitura(), "2026-01", _com_adaptador(INCREMENTAL_PATH))
    msg = str(err.value)
    assert "'full_export'" in msg          # exigida
    assert "'incremental'" in msg          # declarada
    assert "AdaptadorIncremental" in msg   # quem declara
    assert "não mudou" in msg              # a razão, não um erro genérico


def test_a_mensagem_diz_que_nao_se_resolve_mudando_configuracao():
    """A capacidade é propriedade da origem. Sem isto o adotante passaria a
    tarde procurando a chave de configuração que a destrava."""
    with pytest.raises(AdapterCapabilityError) as err:
        reconstruct_edition(BronzeQueAcusaLeitura(), "2026-01", _com_adaptador(INCREMENTAL_PATH))
    assert "não uma mudança de configuração" in str(err.value)


# --------------------------------------------------------------------------
# Distinguível de ciclo inexistente
# --------------------------------------------------------------------------

def test_erro_de_capacidade_nao_se_confunde_com_ciclo_inexistente(spark, bronze_sample):
    """Dois problemas diferentes, dois tipos diferentes: um é origem errada para
    a funcionalidade, o outro é pedido de um ciclo que não foi exportado."""
    assert not issubclass(AdapterCapabilityError, CicloSemExportError)
    assert not issubclass(CicloSemExportError, AdapterCapabilityError)

    with pytest.raises(CicloSemExportError):
        reconstruct_edition(bronze_sample, "2099-12", _com_adaptador(FULL_PATH))


# --------------------------------------------------------------------------
# full_export continua funcionando como antes
# --------------------------------------------------------------------------

def test_origem_full_export_reconstroi_normalmente(spark, bronze_sample):
    edicao = reconstruct_edition(bronze_sample, "2026-01", _com_adaptador(FULL_PATH))
    assert edicao.ciclo == "2026-01"
    assert set(CORE_MARTS) <= set(edicao.models)
    assert edicao.silver.count() > 0


def test_o_adaptador_de_referencia_satisfaz_a_exigencia(spark, bronze_sample):
    """O caminho padrão do projeto não pode ter sido quebrado pela checagem."""
    edicao = reconstruct_edition(bronze_sample, "2026-01", _com_adaptador("reference"))
    assert set(CORE_MARTS) <= set(edicao.models)


def test_o_adaptador_de_csv_satisfaz_a_exigencia(spark, bronze_sample):
    edicao = reconstruct_edition(bronze_sample, "2026-01", _com_adaptador("csv_files"))
    assert set(CORE_MARTS) <= set(edicao.models)
