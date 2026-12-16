"""Testes do adaptador de CSV de disco (issue #22).

Estes testes são a **prova da fronteira**, não a prova do adaptador. A pergunta
que respondem é: um segundo adaptador, escrito depois do protocolo e sem
cumplicidade com ele, roda o pipeline inteiro sem que nenhuma linha do núcleo
mude?

O teste central é `test_pipeline_completo_sobre_csvs`: bronze, silver, gate e
gold, ponta a ponta, sobre CSVs escritos à mão — sem credencial e sem rede.
"""
from __future__ import annotations

import copy

import pytest

from servicedesk_pipeline import ingest_bronze, transform_gold, transform_silver
from servicedesk_pipeline.adapters import resolve_adapter
from servicedesk_pipeline.adapters.base import CAPABILITY_FULL_EXPORT
from servicedesk_pipeline.adapters.csv_files import CsvAdapterError, CsvFilesAdapter
from servicedesk_pipeline.config import Settings, load_settings
from servicedesk_pipeline.contract import CORE_MARTS, FACT_TICKETS_SCHEMA
from servicedesk_pipeline.io_utils import read_table
from servicedesk_pipeline.quality_checks import check_silver

ADAPTER_PATH = "servicedesk_pipeline.adapters.csv_files:CsvFilesAdapter"

COLUNAS = [
    "ticket_id", "opened_at", "closed_at", "status", "priority", "category",
    "channel", "site", "technician_id", "technician_name", "requester_id",
    "first_response_minutes", "resolution_minutes", "satisfaction_score",
    "reopened", "export_date",
]


def _linha(ticket_id: str, export_date: str, **over) -> str:
    base = {
        "ticket_id": ticket_id, "opened_at": "2026-01-05T09:00:00",
        "closed_at": "2026-01-05T13:00:00", "status": "Resolvido",
        "priority": "Alta", "category": "Rede", "channel": "Portal", "site": "SP",
        "technician_id": "T100", "technician_name": "Ana", "requester_id": "U1",
        "first_response_minutes": "15", "resolution_minutes": "240",
        "satisfaction_score": "5", "reopened": "false", "export_date": export_date,
    }
    base.update(over)
    return ",".join(str(base[c]) for c in COLUNAS)


def _escreve_exports(directory, ciclos=2) -> None:
    """Um CSV por export, nomeado com a data de referência — a convenção usual."""
    directory.mkdir(parents=True, exist_ok=True)
    for i in range(ciclos):
        mes = i + 1
        ref = f"2026-0{mes}-28T23:59:59"
        linhas = [",".join(COLUNAS)]
        # a base INTEIRA a cada export: é o que full_export significa
        for j in range(mes):
            linhas.append(
                _linha(
                    f"CH{j}",
                    ref,
                    opened_at=f"2026-0{j + 1}-05T09:00:00",
                    closed_at=f"2026-0{j + 1}-05T13:00:00",
                )
            )
        # um ainda aberto, para haver backlog
        linhas.append(
            _linha(
                f"CH-aberto-{mes}", ref, status="Aberto", closed_at="",
                resolution_minutes="", satisfaction_score="",
                opened_at=f"2026-0{mes}-20T08:00:00",
            )
        )
        (directory / f"tickets_2026-0{mes}-28.csv").write_text(
            "\n".join(linhas) + "\n", encoding="utf-8"
        )


@pytest.fixture()
def csv_settings(tmp_path):
    """Configuração apontando para CSVs. É só isto que o adotante muda."""
    raw = copy.deepcopy(load_settings().raw)
    raw["source"] = {
        "adapter": ADAPTER_PATH,
        "options": {"directory": str(tmp_path / "exports")},
    }
    raw["storage"]["table_format"] = "parquet"
    raw["storage"]["backend"] = "local"
    raw["storage"]["local_root"] = str(tmp_path / "lake")
    _escreve_exports(tmp_path / "exports")
    return Settings(raw=raw)


# --------------------------------------------------------------------------
# O protocolo
# --------------------------------------------------------------------------

def test_declara_full_export():
    assert CsvFilesAdapter.capability == CAPABILITY_FULL_EXPORT


def test_resolve_pela_configuracao_sem_estar_embutido(csv_settings):
    """Pelo caminho pontilhado — exatamente como um adaptador de terceiro."""
    assert isinstance(resolve_adapter(csv_settings), CsvFilesAdapter)


def test_entrega_um_export_por_arquivo_em_ordem(spark, csv_settings):
    exports = list(CsvFilesAdapter().fetch_exports(spark, csv_settings))
    assert len(exports) == 2
    assert [e.source for e in exports] == sorted(e.source for e in exports)


def test_entrega_tudo_como_texto(spark, csv_settings):
    """Tipagem é da silver, que tem o gate por trás. Inferir aqui faria cada
    arquivo decidir o seu, e um CSV com coluna vazia mudaria o esquema."""
    export = next(iter(CsvFilesAdapter().fetch_exports(spark, csv_settings)))
    assert {f.dataType.simpleString() for f in export.frame.schema.fields} == {"string"}


# --------------------------------------------------------------------------
# O caminho completo, hermético
# --------------------------------------------------------------------------

def test_cadeia_completa_em_memoria(spark, csv_settings):
    """A mesma prova de `test_pipeline_completo_sobre_csvs`, sem escrever em
    disco — bronze montada em memória.

    Existe porque o teste de ponta a ponta precisa de `winutils.exe` e não roda
    no Windows, onde este projeto é desenvolvido: sem esta versão, a prova
    central da fronteira só seria verificável na CI. As duas são mantidas: esta
    cobre a lógica em qualquer máquina, aquela cobre o caminho de escrita real.
    """
    from functools import reduce

    from servicedesk_pipeline.ingest_bronze import to_bronze

    exports = list(CsvFilesAdapter().fetch_exports(spark, csv_settings))
    bronze = reduce(
        lambda a, b: a.unionByName(b),
        [to_bronze(e.frame, e.source) for e in exports],
    )
    assert bronze.count() == 5

    silver = transform_silver.clean(bronze, csv_settings)
    assert silver.count() == 4
    check_silver(silver, csv_settings)

    models = transform_gold.build_gold(silver, csv_settings.extra_marts)
    assert set(CORE_MARTS) <= set(models)
    assert set(models["fact_tickets"].columns) == set(FACT_TICKETS_SCHEMA)


def test_pipeline_completo_sobre_csvs(spark, csv_settings):
    """A prova: bronze → silver → gate → gold sobre CSVs, sem uma linha do
    núcleo mudada. Se isto exigisse mexer no núcleo, o protocolo estaria errado."""
    ingest_bronze.run(spark, csv_settings)
    bronze = read_table(spark, csv_settings.table_path("bronze", "tickets"), csv_settings)
    assert bronze.count() == 5  # export 1: 1+1 linhas; export 2: 2+1

    silver = transform_silver.clean(bronze, csv_settings)
    # última versão por chamado, com os códigos canônicos já traduzidos
    assert silver.count() == 4
    assert {r["status"] for r in silver.select("status").distinct().collect()} <= {
        "open", "in_progress", "resolved", "cancelled"
    }

    check_silver(silver, csv_settings)  # o gate aprova: não levanta

    models = transform_gold.build_gold(silver, csv_settings.extra_marts)
    assert set(CORE_MARTS) <= set(models)
    assert set(models["fact_tickets"].columns) == set(FACT_TICKETS_SCHEMA)


def test_edicao_reconstruida_funciona_sobre_csvs(spark, csv_settings):
    """Capacidade full_export satisfeita: cada CSV traz a base inteira, então o
    corte por data de referência reproduz o universo da época."""
    from servicedesk_pipeline.reconstruct import reconstruct_edition

    ingest_bronze.run(spark, csv_settings)
    bronze = read_table(spark, csv_settings.table_path("bronze", "tickets"), csv_settings)

    edicao = reconstruct_edition(bronze, "2026-01", csv_settings)
    assert set(CORE_MARTS) <= set(edicao.models)
    # a edição de janeiro não enxerga o que só apareceu no export de fevereiro
    ids = {r["ticket_id"] for r in edicao.silver.select("ticket_id").collect()}
    assert "CH-aberto-2" not in ids


# --------------------------------------------------------------------------
# As opções são do adaptador, e ele as valida
# --------------------------------------------------------------------------

def _com_options(settings, options) -> Settings:
    raw = copy.deepcopy(settings.raw)
    raw["source"]["options"] = options
    return Settings(raw=raw)


def test_diretorio_e_obrigatorio(csv_settings):
    with pytest.raises(CsvAdapterError) as err:
        CsvFilesAdapter().prepare(_com_options(csv_settings, {}))
    assert "directory" in str(err.value)


def test_diretorio_inexistente_falha_antes_do_spark(csv_settings):
    """`prepare` roda antes da SparkSession: diretório errado falha em um
    segundo, não depois de subir a sessão."""
    with pytest.raises(CsvAdapterError) as err:
        CsvFilesAdapter().prepare(_com_options(csv_settings, {"directory": "/nao/existe"}))
    assert "não é um diretório" in str(err.value)


def test_opcao_desconhecida_e_recusada(csv_settings):
    s = _com_options(csv_settings, {"directory": ".", "delimitador": ";"})
    with pytest.raises(CsvAdapterError) as err:
        CsvFilesAdapter().prepare(s)
    msg = str(err.value)
    assert "delimitador" in msg
    assert "delimiter" in msg  # lista as aceitas


def test_diretorio_sem_csv_falha_em_vez_de_publicar_vazio(spark, csv_settings, tmp_path):
    vazio = tmp_path / "vazio"
    vazio.mkdir()
    s = _com_options(csv_settings, {"directory": str(vazio)})
    with pytest.raises(CsvAdapterError) as err:
        list(CsvFilesAdapter().fetch_exports(spark, s))
    assert "Nenhum arquivo" in str(err.value)


def test_delimitador_configuravel(spark, csv_settings, tmp_path):
    """CSV brasileiro costuma vir com ponto e vírgula."""
    pv = tmp_path / "pv"
    pv.mkdir()
    linhas = [";".join(COLUNAS), _linha("CH9", "2026-01-28T23:59:59").replace(",", ";")]
    (pv / "tickets_2026-01-28.csv").write_text("\n".join(linhas) + "\n", encoding="utf-8")

    s = _com_options(csv_settings, {"directory": str(pv), "delimiter": ";"})
    export = next(iter(CsvFilesAdapter().fetch_exports(spark, s)))
    assert export.frame.columns == COLUNAS
    assert export.frame.count() == 1


def test_padrao_de_nome_configuravel(spark, csv_settings, tmp_path):
    outro = tmp_path / "txt"
    outro.mkdir()
    (outro / "export_01.txt").write_text(
        ",".join(COLUNAS) + "\n" + _linha("CH9", "2026-01-28T23:59:59") + "\n",
        encoding="utf-8",
    )
    s = _com_options(csv_settings, {"directory": str(outro), "pattern": "*.txt"})
    assert len(list(CsvFilesAdapter().fetch_exports(spark, s))) == 1
