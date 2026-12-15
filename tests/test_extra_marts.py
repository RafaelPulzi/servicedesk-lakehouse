"""Testes das marts adicionais do adotante (issue #24, ADR 0006).

Testados pela seam existente, `build_gold` — é por ela que as marts núcleo são
testadas, e as adicionais não merecem uma seam nova.

A pergunta que estes testes respondem é: o adotante consegue acrescentar uma
métrica própria sem tocar no núcleo, e o núcleo continua opinativo?
"""
from __future__ import annotations

import copy

import pytest

from servicedesk_pipeline.config import Settings, load_settings
from servicedesk_pipeline.contract import CORE_MARTS
from servicedesk_pipeline.marts import (
    ExtraMart,
    MartConfigError,
    MartSqlError,
    load_extra_marts,
)
from servicedesk_pipeline.transform_gold import build_gold

SQL_POR_SITE = """
SELECT cycle, site, COUNT(*) AS total_tickets
FROM fact_tickets
WHERE site IS NOT NULL
GROUP BY cycle, site
"""


def _extra(**kwargs) -> dict:
    base = {"name": "mart_sla_por_site", "sql": SQL_POR_SITE}
    base.update(kwargs)
    return base


def _settings_com(extra: list[dict]) -> Settings:
    raw = copy.deepcopy(load_settings().raw)
    raw["marts"] = {"extra": extra}
    return Settings(raw=raw)


# --------------------------------------------------------------------------
# O adotante acrescenta uma métrica própria
# --------------------------------------------------------------------------

def test_mart_adicional_e_materializada_junto_das_nucleo(silver_sample):
    models = build_gold(silver_sample, [ExtraMart("mart_sla_por_site", SQL_POR_SITE)])
    assert "mart_sla_por_site" in models
    # e o catálogo núcleo continua inteiro
    assert set(CORE_MARTS) <= set(models)


def test_mart_adicional_vem_depois_do_catalogo_nucleo(silver_sample):
    """A ordem importa: o SQL do adotante consulta as marts núcleo, então elas
    precisam existir antes — e o write da gold segue esta ordem."""
    models = build_gold(silver_sample, [ExtraMart("mart_sla_por_site", SQL_POR_SITE)])
    nomes = list(models)
    for nucleo in CORE_MARTS:
        assert nomes.index(nucleo) < nomes.index("mart_sla_por_site")


def test_sql_do_adotante_consulta_o_fato_pelo_nome_do_contrato(silver_sample):
    models = build_gold(silver_sample, [ExtraMart("mart_sla_por_site", SQL_POR_SITE)])
    mart = models["mart_sla_por_site"]
    assert mart.count() > 0
    assert set(mart.columns) == {"cycle", "site", "total_tickets"}


def test_sql_do_adotante_consulta_as_marts_nucleo_pelos_nomes_do_contrato(silver_sample):
    """Critério explícito: as marts núcleo também são contrato público."""
    sql = "SELECT cycle, total_tickets * 2 AS dobro FROM mart_cycle_kpi"
    models = build_gold(silver_sample, [ExtraMart("mart_derivada", sql)])
    assert models["mart_derivada"].count() > 0


def test_mart_adicional_pode_se_apoiar_na_anterior(silver_sample):
    models = build_gold(
        silver_sample,
        [
            ExtraMart("mart_base", SQL_POR_SITE),
            ExtraMart("mart_sobre_a_base", "SELECT site FROM mart_base"),
        ],
    )
    assert models["mart_sobre_a_base"].count() > 0


def test_sem_marts_adicionais_a_gold_e_exatamente_o_catalogo_nucleo(silver_sample):
    models = build_gold(silver_sample)
    assert set(models) == {"fact_tickets", *CORE_MARTS}


# --------------------------------------------------------------------------
# SQL inválido culpa a mart DELE
# --------------------------------------------------------------------------

def test_sql_invalido_falha_comecando_pelo_nome_da_mart(silver_sample):
    """Sem isto, o adotante recebe um AnalysisException do Spark e precisa
    descobrir de qual das suas consultas veio."""
    with pytest.raises(MartSqlError) as err:
        build_gold(
            silver_sample,
            [ExtraMart("mart_com_erro", "SELECT coluna_que_nao_existe FROM fact_tickets")],
        )
    assert str(err.value).startswith("mart_com_erro:")


def test_mensagem_de_erro_diz_o_que_e_consultavel(silver_sample):
    with pytest.raises(MartSqlError) as err:
        build_gold(silver_sample, [ExtraMart("mart_ruim", "SELECT * FROM tabela_inexistente")])
    msg = str(err.value)
    assert "fact_tickets" in msg
    assert "mart_cycle_kpi" in msg
    assert "marts.extra" in msg


def test_a_falha_aparece_na_construcao_e_nao_no_write(silver_sample):
    """`SELECT` preguiçoso só estouraria na hora de escrever, longe da causa."""
    with pytest.raises(MartSqlError):
        build_gold(silver_sample, [ExtraMart("mart_ruim", "SELECT nao_existe FROM fact_tickets")])


# --------------------------------------------------------------------------
# O catálogo núcleo não é substituível
# --------------------------------------------------------------------------

@pytest.mark.parametrize("reservado", [*CORE_MARTS, "fact_tickets", "silver_tickets"])
def test_nome_reservado_do_nucleo_e_recusado(reservado):
    with pytest.raises(MartConfigError) as err:
        load_extra_marts([_extra(name=reservado)])
    msg = str(err.value)
    assert reservado in msg
    assert "reservado" in msg


def test_nome_reservado_nao_sobrescreve_a_mart_nucleo(silver_sample):
    """A recusa é o ponto: sobrescrever silenciosamente trocaria a métrica que o
    projeto promete por outra, com o mesmo nome."""
    original = build_gold(silver_sample)["mart_cycle_kpi"]
    with pytest.raises(MartConfigError):
        load_extra_marts([_extra(name="mart_cycle_kpi", sql="SELECT 1 AS cycle")])
    assert build_gold(silver_sample)["mart_cycle_kpi"].columns == original.columns


# --------------------------------------------------------------------------
# Declaração inválida na configuração
# --------------------------------------------------------------------------

def test_ausente_ou_vazio_e_o_caso_normal():
    assert load_extra_marts(None) == ()
    assert load_extra_marts([]) == ()


def test_nome_duplicado_e_recusado():
    with pytest.raises(MartConfigError) as err:
        load_extra_marts([_extra(), _extra()])
    assert "mais de uma vez" in str(err.value)


@pytest.mark.parametrize(
    "nome", ["../fora", "esquema.tabela", "com espaco", "MAIUSCULA", "9comeca_com_digito", ""]
)
def test_nome_invalido_como_tabela_e_recusado(nome):
    """O nome vira caminho de tabela na gold e view temporária no Spark."""
    with pytest.raises(MartConfigError):
        load_extra_marts([_extra(name=nome)])


def test_sql_vazio_e_recusado():
    with pytest.raises(MartConfigError) as err:
        load_extra_marts([_extra(sql="   ")])
    assert "sql" in str(err.value)


def test_chave_desconhecida_na_declaracao_e_recusada():
    with pytest.raises(MartConfigError) as err:
        load_extra_marts([{**_extra(), "materialize": True}])
    assert "materialize" in str(err.value)


def test_formato_errado_da_lista_e_recusado():
    with pytest.raises(MartConfigError):
        load_extra_marts({"name": "x", "sql": "SELECT 1"})
    with pytest.raises(MartConfigError):
        load_extra_marts(["SELECT 1"])


# --------------------------------------------------------------------------
# Chega pela configuração, e falha antes do Spark
# --------------------------------------------------------------------------

def test_mart_adicional_chega_pela_configuracao():
    s = _settings_com([_extra()])
    assert s.extra_marts == (ExtraMart("mart_sla_por_site", SQL_POR_SITE.strip()),)


def test_colisao_de_nome_falha_na_validacao_da_configuracao():
    """Antes de subir o Spark (issue #10), não no meio da gold."""
    from servicedesk_pipeline.settings_schema import ConfigurationError, validate_settings

    with pytest.raises(ConfigurationError) as err:
        validate_settings(_settings_com([_extra(name="mart_cycle_kpi")]))
    assert "mart_cycle_kpi" in str(err.value)


def test_edicao_reconstruida_traz_as_marts_do_adotante(spark, tmp_path):
    """Uma edição reconstruída com menos marts que a execução normal seria uma
    gold diferente com cara de igual."""
    from datetime import datetime

    from servicedesk_pipeline.generate_data import generate_exports, write_raw
    from servicedesk_pipeline.ingest_bronze import to_bronze
    from servicedesk_pipeline.reconstruct import reconstruct_edition

    s = _settings_com([_extra()])
    s.raw["storage"]["table_format"] = "parquet"
    s.raw["storage"]["backend"] = "local"
    s.raw["storage"]["local_root"] = str(tmp_path)

    exports = generate_exports(40, cycles=2, seed=7, start=datetime(2026, 1, 1, 8))
    write_raw(exports, s.raw_path(), s.raw_format)
    bronze = to_bronze(spark.read.json(f"{s.raw_path()}/*.jsonl"), "teste")

    edicao = reconstruct_edition(bronze, "2026-01", s)
    assert "mart_sla_por_site" in edicao.models
    assert set(CORE_MARTS) <= set(edicao.models)
