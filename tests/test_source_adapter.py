"""Testes da fronteira de adaptador de origem (issue #20, ADR 0004).

O que se testa aqui é a **fronteira**, não um adaptador: que o contrato existe,
que a capacidade é declarada e validada, que o adaptador vem da configuração, e
que o núcleo consegue ingerir de um adaptador que ele nunca viu.

O último é o teste que importa: um adaptador escrito aqui no arquivo de teste,
sem relação nenhuma com o projeto, alimenta a bronze. Se isso exigisse mexer no
núcleo, a fronteira estaria no lugar errado.
"""
from __future__ import annotations

import copy

import pytest

from servicedesk_pipeline import ingest_bronze
from servicedesk_pipeline.adapters import (
    CAPABILITIES,
    CAPABILITY_FULL_EXPORT,
    CAPABILITY_INCREMENTAL,
    REQUIRED_FIELDS,
    AdapterCapabilityError,
    AdapterError,
    Export,
    SourceAdapter,
    UnknownAdapterError,
    resolve_adapter,
)
from servicedesk_pipeline.adapters.reference import ReferenceAdapter
from servicedesk_pipeline.config import Settings
from servicedesk_pipeline.io_utils import read_table


def _with_source(settings: Settings, adapter: str, root=None) -> Settings:
    raw = copy.deepcopy(settings.raw)
    raw["source"] = {"adapter": adapter}
    if root is not None:
        raw["storage"]["local_root"] = str(root)
    return Settings(raw=raw)


def _row(**overrides) -> dict:
    base = {
        "ticket_id": "CH0", "opened_at": "2026-11-03T08:00:00",
        "closed_at": "2026-11-03T12:00:00", "channel": "Portal",
        "category": "Rede", "priority": "Alta", "technician_id": "T100",
        "technician_name": "Ana", "requester_id": "U1", "site": "SP",
        "status": "Resolvido", "first_response_minutes": 30,
        "resolution_minutes": 240, "satisfaction_score": 5, "reopened": False,
        "export_date": "2026-11-30T23:59:59",
    }
    base.update(overrides)
    return base


# Um adaptador escrito fora do projeto. É deliberadamente trivial: a pergunta
# não é se ele é bom, é se o núcleo consegue consumi-lo sem saber que existe.
class _AdaptadorDeTeste(SourceAdapter):
    capability = CAPABILITY_FULL_EXPORT

    def __init__(self, exports=2):
        self.exports = exports
        self.preparou = False

    def prepare(self, settings):
        self.preparou = True

    def fetch_exports(self, spark, settings):
        for i in range(self.exports):
            rows = [_row(ticket_id=f"CH{i}{j}") for j in range(3)]
            yield Export(frame=spark.createDataFrame(rows), source=f"memoria://lote-{i}")


class _AdaptadorIncremental(SourceAdapter):
    capability = CAPABILITY_INCREMENTAL

    def fetch_exports(self, spark, settings):
        return iter(())


# --------------------------------------------------------------------------
# O contrato de entrada
# --------------------------------------------------------------------------

def test_contrato_de_entrada_documenta_campos_e_tipos():
    """Quem escreve um adaptador precisa saber o que entregar sem ler o núcleo."""
    assert "export_date" in REQUIRED_FIELDS
    assert "ticket_id" in REQUIRED_FIELDS
    # cada campo traz tipo e significado, não só o nome
    for campo, descricao in REQUIRED_FIELDS.items():
        assert "—" in descricao, campo


def test_contrato_cobre_o_que_a_silver_consome(spark, settings):
    """Prende o contrato declarado ao que o pipeline de fato lê: um export com
    exatamente os campos obrigatórios atravessa a limpeza da silver."""
    from servicedesk_pipeline.transform_silver import clean

    linha = {campo: _row()[campo] for campo in REQUIRED_FIELDS}
    silver = clean(spark.createDataFrame([linha]), settings)
    assert silver.count() == 1
    assert silver.collect()[0]["status"] == "resolved"


# --------------------------------------------------------------------------
# Capacidade declarada
# --------------------------------------------------------------------------

def test_adaptador_de_referencia_declara_full_export():
    assert ReferenceAdapter.capability == CAPABILITY_FULL_EXPORT


def test_toda_capacidade_declarada_e_conhecida():
    for cls in (ReferenceAdapter, _AdaptadorDeTeste, _AdaptadorIncremental):
        assert cls.capability in CAPABILITIES, cls.__name__


def test_adaptador_sem_capacidade_e_recusado_na_definicao():
    """O erro aparece ao definir a classe, não na primeira execução."""
    with pytest.raises(AdapterCapabilityError) as err:
        class _SemCapacidade(SourceAdapter):
            def fetch_exports(self, spark, settings):
                return iter(())
    assert "capability" in str(err.value)


def test_capacidade_desconhecida_e_recusada_listando_as_aceitas():
    with pytest.raises(AdapterCapabilityError) as err:
        class _CapacidadeEstranha(SourceAdapter):
            capability = "streaming"

            def fetch_exports(self, spark, settings):
                return iter(())
    msg = str(err.value)
    assert "streaming" in msg
    for cap in CAPABILITIES:
        assert cap in msg


# --------------------------------------------------------------------------
# Resolução por configuração
# --------------------------------------------------------------------------

def test_adaptador_embutido_vem_da_configuracao(settings):
    assert isinstance(resolve_adapter(_with_source(settings, "reference")), ReferenceAdapter)


def test_adaptador_de_terceiro_resolve_pelo_caminho_pontilhado(settings):
    """O caminho que o adotante usa: a classe dele, no pacote dele."""
    s = _with_source(settings, "tests.test_source_adapter:_AdaptadorDeTeste")
    assert isinstance(resolve_adapter(s), _AdaptadorDeTeste)


def test_adaptador_inexistente_falha_explicando_os_formatos(settings):
    with pytest.raises(UnknownAdapterError) as err:
        resolve_adapter(_with_source(settings, "jira"))
    msg = str(err.value)
    assert "reference" in msg
    assert "pacote.modulo:Classe" in msg


def test_modulo_inexistente_falha_nomeando_o_modulo(settings):
    with pytest.raises(UnknownAdapterError) as err:
        resolve_adapter(_with_source(settings, "pacote.que.nao.existe:Adaptador"))
    assert "pacote.que.nao.existe" in str(err.value)


def test_classe_que_nao_e_adaptador_e_recusada(settings):
    with pytest.raises(UnknownAdapterError) as err:
        resolve_adapter(_with_source(settings, "servicedesk_pipeline.config:Settings"))
    assert "SourceAdapter" in str(err.value)


# --------------------------------------------------------------------------
# O núcleo ingere de um adaptador que nunca viu
# --------------------------------------------------------------------------

def test_bronze_ingere_de_adaptador_desconhecido_pelo_nucleo(spark, settings, tmp_path):
    """Nenhuma linha do núcleo conhece `_AdaptadorDeTeste`, e ainda assim ele
    alimenta a bronze — export a export, com proveniência."""
    s = _with_source(settings, "reference", root=tmp_path)
    s.raw["storage"]["table_format"] = "parquet"

    ingest_bronze.run(spark, s, _AdaptadorDeTeste(exports=2))

    bronze = read_table(spark, s.table_path("bronze", "tickets"), s)
    assert bronze.count() == 6  # 2 exports x 3 chamados
    fontes = {r["_source"] for r in bronze.select("_source").distinct().collect()}
    assert fontes == {"memoria://lote-0", "memoria://lote-1"}


def test_adaptador_que_nao_entrega_nada_falha_explicitamente(spark, settings, tmp_path):
    """Bronze vazia em silêncio viraria relatório vazio publicado."""
    s = _with_source(settings, "reference", root=tmp_path)
    s.raw["storage"]["table_format"] = "parquet"

    with pytest.raises(AdapterError) as err:
        ingest_bronze.run(spark, s, _AdaptadorDeTeste(exports=0))
    assert "_AdaptadorDeTeste" in str(err.value)


def test_prepare_e_opcional_e_nao_faz_nada_por_padrao(settings):
    """Adaptador de API não tem carga para materializar."""
    adaptador = _AdaptadorIncremental()
    assert adaptador.prepare(settings) is None
