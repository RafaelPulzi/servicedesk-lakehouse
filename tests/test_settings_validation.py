"""Testes da validação fail-fast da configuração (issue #10).

Nenhum destes testes sobe Spark, de propósito: o valor da funcionalidade é
exatamente que o erro aparece **antes** disso. Um teste daqui que precisasse de
SparkSession estaria provando o contrário do que se quer.
"""
from __future__ import annotations

import copy

import pytest

from servicedesk_pipeline import sla
from servicedesk_pipeline.config import Settings, load_settings
from servicedesk_pipeline.settings_schema import ConfigurationError, validate_settings


# Variáveis de ambiente que sobrepõem a configuração. A CI exporta algumas
# (STORAGE_BACKEND, TABLE_FORMAT) para rodar hermética em parquet — e como esta
# validação checa os valores EFETIVOS, um override do ambiente mascararia o
# valor que o teste acabou de escrever no YAML. Limpamos todas: os dois testes
# que exercitam override declaram o seu explicitamente.
CONFIG_ENV_VARS = (
    "AWS_REGION", "CYCLES", "CYCLE_ANCHOR", "LOCAL_ROOT", "PG_DATABASE",
    "PG_HOST", "PG_PASSWORD", "PG_PORT", "PG_SCHEMA", "PG_USER",
    "SOURCE_ADAPTER", "STORAGE_BACKEND", "TABLE_FORMAT", "TICKETS_PER_RUN",
)


@pytest.fixture(autouse=True)
def _sem_overrides_de_ambiente(monkeypatch):
    for var in CONFIG_ENV_VARS:
        monkeypatch.delenv(var, raising=False)


@pytest.fixture()
def raw():
    return copy.deepcopy(load_settings().raw)


def _validar(raw: dict) -> None:
    validate_settings(Settings(raw=raw))


# --------------------------------------------------------------------------
# A configuração que vem no projeto é válida
# --------------------------------------------------------------------------

def test_configuracao_do_projeto_e_valida(raw):
    _validar(raw)  # não levanta


# --------------------------------------------------------------------------
# Forma e tipo
# --------------------------------------------------------------------------

def test_enum_invalido_lista_os_valores_aceitos(raw):
    raw["storage"]["backend"] = "s4"
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    msg = str(err.value)
    assert "storage.backend" in msg
    assert "'local'" in msg and "'s3'" in msg
    assert "s4" in msg


def test_tipo_invalido_aponta_a_chave(raw):
    raw["spark"]["shuffle_partitions"] = "oito"
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "spark.shuffle_partitions" in str(err.value)


def test_valor_fora_de_faixa_e_recusado(raw):
    raw["spark"]["shuffle_partitions"] = 0
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "greater than 0" in str(err.value)


def test_porta_invalida_e_recusada(raw):
    raw["serving"]["postgres"]["port"] = 99999
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "port" in str(err.value)


def test_todos_os_problemas_de_forma_vem_de_uma_vez(raw):
    """Descobrir um erro por execução, com Spark subindo no meio, é o que
    torna configuração errada cara."""
    raw["storage"]["backend"] = "s4"
    raw["storage"]["table_format"] = "orc"
    raw["spark"]["shuffle_partitions"] = -1
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    msg = str(err.value)
    assert "storage.backend" in msg
    assert "storage.table_format" in msg
    assert "spark.shuffle_partitions" in msg


# --------------------------------------------------------------------------
# Erro de digitação
# --------------------------------------------------------------------------

def test_chave_digitada_errada_e_apontada_com_as_conhecidas(raw):
    """Uma chave a mais costuma ser uma chave a menos escrita errado — e sem
    esta checagem ela viraria um default silencioso."""
    raw["ingestion"]["tickets_per_runn"] = raw["ingestion"].pop("tickets_per_run")
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    msg = str(err.value)
    assert "tickets_per_runn" in msg
    assert "tickets_per_run" in msg


def test_secao_desconhecida_e_apontada(raw):
    raw["slaa"] = {"key": "priority"}
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "slaa" in str(err.value)
    assert "sla_policy" in str(err.value)


def test_chave_obrigatoria_ausente_e_nomeada(raw):
    del raw["ingestion"]["cycles"]
    raw["ingestion"].pop("raw_format")
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "raw_format" in str(err.value)


# --------------------------------------------------------------------------
# Regras de domínio: as mensagens dos loaders chegam aqui
# --------------------------------------------------------------------------

def test_erro_de_dominio_do_sla_aparece_na_validacao(raw):
    del raw["sla_policy"]["resolution"]["default_hours"]
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    msg = str(err.value)
    assert "sla_policy" in msg
    # a mensagem que ENSINA, vinda do loader de domínio, é preservada
    assert "fallback" in msg


def test_erro_de_dominio_do_gate_aparece_na_validacao(raw):
    raw["quality"]["severity"] = {"ticket_id_unique": "off"}
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    msg = str(err.value)
    assert "quality" in msg
    assert "estrutural" in msg


def test_erro_de_dominio_do_status_map_aparece_na_validacao(raw):
    raw["status_map"] = {"Aberto": "open"}
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "status_map" in str(err.value)


def test_ancora_de_competencia_invalida_aparece_na_validacao(raw):
    raw["cycle"]["anchor"] = "resolvido"
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "cycle.anchor" in str(err.value)


# --------------------------------------------------------------------------
# Coerência entre seções — o que nenhum loader isolado enxerga
# --------------------------------------------------------------------------

def test_adaptador_que_nao_importa_e_recusado_na_validacao(raw):
    """Erro de digitação no adaptador só apareceria na primeira execução."""
    raw["source"]["adapter"] = "jira"
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "source.adapter" in str(err.value)


def test_chave_de_sla_fora_do_contrato_de_entrada_e_recusada(raw, monkeypatch):
    """Guarda contra deriva: se alguém ampliar as chaves aceitas da política
    sem acrescentar o atributo ao contrato de entrada, nenhum adaptador vai
    entregá-lo e o prazo cairia sempre no fallback, em silêncio."""
    monkeypatch.setattr(
        sla, "ALLOWED_KEYS", (*sla.ALLOWED_KEYS, ("priority", "departamento"))
    )
    raw["sla_policy"]["key"] = "priority+departamento"
    raw["sla_policy"]["resolution"] = {
        "default_hours": 72,
        "rules": [{"priority": "Alta", "departamento": "TI", "hours": 8}],
    }
    # a chave vale para os dois prazos; sem ajustar o de primeira resposta, o
    # erro que apareceria seria o do loader, não o de coerência entre seções
    raw["sla_policy"].pop("first_response", None)
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    msg = str(err.value)
    assert "departamento" in msg
    assert "contrato de entrada" in msg


# --------------------------------------------------------------------------
# Overrides de ambiente entram na validação
# --------------------------------------------------------------------------

def test_override_de_ambiente_invalido_e_pego(raw, monkeypatch):
    """É onde os erros de produção costumam estar: o YAML está certo e a
    variável de ambiente do agendador não."""
    monkeypatch.setenv("TABLE_FORMAT", "orc")
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "storage.table_format" in str(err.value)
    assert "orc" in str(err.value)


def test_override_de_ambiente_valido_passa(raw, monkeypatch):
    monkeypatch.setenv("TABLE_FORMAT", "parquet")
    monkeypatch.setenv("STORAGE_BACKEND", "s3")
    _validar(raw)  # não levanta
