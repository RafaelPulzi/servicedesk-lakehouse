"""O exemplo trabalhado, verificado como um adaptador de adotante qualquer.

Este arquivo tem dois papéis. O primeiro é herdar o kit de teste de contrato,
que é exatamente o que o README manda o adotante fazer — se o exemplo não
passasse no próprio kit que o projeto entrega, o kit não valeria nada.

O segundo é fixar as **quatro derivações**, que são a razão de o exemplo
existir: elas são a resposta em código à pergunta "por que eu não posso só
renomear minhas colunas?" (ADR 0004, confirmado por medição na issue #54).
"""
from __future__ import annotations

from pathlib import Path

import pytest

from examples.glpi.adapter import (
    CONSUMIDAS,
    RENOMEACOES,
    GlpiAdapterError,
    GlpiCsvAdapter,
    identificador_de_tecnico,
)
from servicedesk_pipeline.adapters.base import REQUIRED_FIELDS, check_export_contract
from servicedesk_pipeline.adapters.contract_kit import SourceAdapterContract

RAIZ = Path(__file__).resolve().parents[1]
EXPORTS = RAIZ / "examples" / "glpi" / "exports"


class _SettingsDoExemplo:
    """O mínimo que o adaptador lê: as opções dele."""

    def __init__(self, directory=None, **extras):
        self.source_options = {
            "directory": str(directory if directory is not None else EXPORTS),
            **extras,
        }


class TestContratoDoAdaptadorGlpi(SourceAdapterContract):
    """O kit que o README manda o adotante herdar, herdado pelo exemplo."""

    @pytest.fixture
    def adapter(self):
        return GlpiCsvAdapter()

    @pytest.fixture
    def adapter_settings(self):
        return _SettingsDoExemplo()


# --- as quatro derivações --------------------------------------------------
def test_o_export_renomeado_e_derivado_cumpre_o_contrato(spark):
    """O teste que fecha o círculo da issue #54: 12 colunas renomeadas não
    bastavam, e com as 4 derivações o contrato fecha."""
    adaptador = GlpiCsvAdapter()
    exports = list(adaptador.fetch_exports(spark, _SettingsDoExemplo()))
    assert len(exports) == 3, "são três exports mensais no exemplo"
    for export in exports:
        check_export_contract(export.frame.columns, export.source)


def test_renomear_sozinho_nao_fecharia_o_contrato():
    """Fixa o número que decidiu a issue #54, agora sobre o exemplo real."""
    faltariam = sorted(set(REQUIRED_FIELDS) - set(RENOMEACOES.values()))
    assert faltariam == [
        "export_date",
        "first_response_minutes",
        "reopened",
        "technician_id",
    ]
    assert len(RENOMEACOES) == 12


def test_a_data_de_referencia_vem_do_nome_do_arquivo(spark):
    """Nenhuma ferramenta exporta a própria data de referência."""
    adaptador = GlpiCsvAdapter()
    datas = set()
    for export in adaptador.fetch_exports(spark, _SettingsDoExemplo()):
        valores = {r["export_date"] for r in export.frame.select("export_date").collect()}
        assert len(valores) == 1, "a data de referência é igual em todas as linhas"
        datas |= valores
    assert datas == {
        "2026-01-31 23:59:59",
        "2026-02-28 23:59:59",
        "2026-03-31 23:59:59",
    }


def test_arquivo_sem_data_no_nome_e_recusado(spark, tmp_path):
    (tmp_path / "chamados_sem_data.csv").write_text("ID;Status\n1;Novo\n", encoding="utf-8")
    with pytest.raises(GlpiAdapterError) as erro:
        list(GlpiCsvAdapter().fetch_exports(spark, _SettingsDoExemplo(tmp_path)))
    assert "data no nome" in str(erro.value)


def test_reaberturas_viram_booleano(spark):
    """O GLPI conta; o contrato quer sim ou não."""
    export = next(GlpiCsvAdapter().fetch_exports(spark, _SettingsDoExemplo()))
    valores = {r["reopened"] for r in export.frame.select("reopened").collect()}
    assert valores <= {True, False}
    assert None not in valores, "reopened não aceita nulo no contrato"


def test_primeira_resposta_vira_duracao_e_aceita_nulo(spark):
    """Chamado sem primeiro contato fica FORA do universo da métrica, em vez de
    entrar com um número inventado."""
    export = next(GlpiCsvAdapter().fetch_exports(spark, _SettingsDoExemplo()))
    linhas = export.frame.select("first_response_minutes").collect()
    valores = [r["first_response_minutes"] for r in linhas]
    assert any(v is None for v in valores), "o exemplo precisa ter o caso sem resposta"
    assert all(v >= 0 for v in valores if v is not None)


def test_identificador_de_tecnico_e_derivado_do_nome():
    assert identificador_de_tecnico("Ana Souza") == "ana-souza"
    assert identificador_de_tecnico("Eduarda Alves") == "eduarda-alves"
    # A ressalva honesta do exemplo: homônimo colide, e o exemplo diz isso.
    assert identificador_de_tecnico("Ana Souza") == identificador_de_tecnico("ana souza")


def test_as_colunas_consumidas_nao_chegam_a_bronze(spark):
    """Elas têm espaço no nome, e o Delta recusa isso em nome de coluna."""
    export = next(GlpiCsvAdapter().fetch_exports(spark, _SettingsDoExemplo()))
    for coluna in CONSUMIDAS:
        assert coluna not in export.frame.columns


# --- a configuração do exemplo ---------------------------------------------
def test_a_configuracao_do_exemplo_e_valida():
    """Se a configuração publicada não validasse, o exemplo seria decorativo."""
    from servicedesk_pipeline.config import load_settings
    from servicedesk_pipeline.settings_schema import validate_settings

    settings = load_settings(str(RAIZ / "examples" / "glpi" / "settings.yaml"))
    validate_settings(settings)
    assert settings.source_adapter == "examples.glpi.adapter:GlpiCsvAdapter"


def test_opcao_desconhecida_e_recusada_pelo_adaptador_do_exemplo():
    with pytest.raises(GlpiAdapterError) as erro:
        GlpiCsvAdapter().validate_options(_SettingsDoExemplo(encoding="UTF-8"))
    assert "encoding" in str(erro.value)


def test_o_exemplo_roda_na_ci():
    """O README afirma que o exemplo roda a cada push. Se o passo sumir da CI,
    a afirmação vira falsa em silêncio — e o exemplo volta a ser decoração."""
    ci = (RAIZ / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "examples/glpi/settings.yaml" in ci


def test_o_exemplo_declara_que_o_dado_e_hipotetico():
    """A forma do export é fiel; o dado é gerado. Dizer isso é o mínimo —
    um exemplo que parecesse dado de cliente seria outra coisa."""
    leiame = (RAIZ / "examples" / "glpi" / "README.md").read_text(encoding="utf-8")
    assert "hypothetical operation" in leiame
    assert "no real company's data" in leiame
