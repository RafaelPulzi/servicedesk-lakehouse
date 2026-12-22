"""Testes do kit de teste de contrato (issue #25).

Duas camadas, e a segunda é a que importa:

1. **Os dois adaptadores do projeto passam pela suíte.** Eles são os dois
   primeiros clientes dela, e é por terem origens diferentes — simulada e
   arquivo — que se verifica que o kit testa o CONTRATO, e não a implementação
   de um deles.

2. **Um adaptador propositalmente quebrado em cada ponto é reprovado.** Um kit
   que não reprova o que deveria dá garantia falsa, e é pior que kit nenhum.
   Esta é a razão de as verificações serem funções puras: dá para apontá-las
   direto para uma entrega inválida.
"""
from __future__ import annotations

import copy
from datetime import datetime

import pytest

from servicedesk_pipeline.adapters.base import (
    CAPABILITY_FULL_EXPORT,
    CAPABILITY_INCREMENTAL,
    Export,
    SourceAdapter,
)
from servicedesk_pipeline.adapters.contract_kit import (
    AdapterContractViolation,
    SourceAdapterContract,
    check_convertible_values,
    check_declared_capability,
    check_idempotent_read,
    check_reference_date,
    check_required_fields,
    collect_exports,
)
from servicedesk_pipeline.adapters.csv_files import CsvFilesAdapter
from servicedesk_pipeline.adapters.reference import ReferenceAdapter
from servicedesk_pipeline.config import Settings, load_settings
from pyspark.sql.types import StringType, StructField, StructType

JAN = "2026-01-31T23:59:59"
FEV = "2026-02-28T23:59:59"


def _row(ticket_id: str, export_date: str = JAN, **over) -> dict:
    base = {
        "ticket_id": ticket_id, "opened_at": "2026-01-05T09:00:00",
        "closed_at": "2026-01-05T13:00:00", "status": "Resolvido",
        "priority": "Alta", "category": "Rede", "channel": "Portal", "site": "SP",
        "technician_id": "T100", "technician_name": "Ana", "requester_id": "U1",
        "first_response_minutes": "15", "resolution_minutes": "240",
        "satisfaction_score": "5", "reopened": "false", "export_date": export_date,
    }
    base.update(over)
    return base


# ---------------------------------------------------------------------------
# Camada 1: os dois adaptadores do projeto passam
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def reference_settings(tmp_path_factory):
    raw = copy.deepcopy(load_settings().raw)
    raw["storage"]["local_root"] = str(tmp_path_factory.mktemp("ref"))
    raw["storage"]["table_format"] = "parquet"
    raw["source"]["options"]["cycles"] = 3
    raw["source"]["options"]["tickets_per_run"] = 40
    s = Settings(raw=raw)
    ReferenceAdapter().prepare(s)  # materializa os arquivos raw
    return s


@pytest.fixture(scope="module")
def csv_settings(tmp_path_factory):
    directory = tmp_path_factory.mktemp("csvs")
    colunas = list(_row("x"))
    for i, ref in enumerate((JAN, FEV), start=1):
        linhas = [",".join(colunas)]
        # a base INTEIRA a cada export: é o que full_export significa
        for j in range(i + 1):
            linhas.append(",".join(str(_row(f"CH{j}", ref)[c]) for c in colunas))
        (directory / f"tickets_2026-0{i}.csv").write_text(
            "\n".join(linhas) + "\n", encoding="utf-8"
        )
    raw = copy.deepcopy(load_settings().raw)
    raw["source"] = {"adapter": "csv_files", "options": {"directory": str(directory)}}
    return Settings(raw=raw)


class TestAdaptadorDeReferencia(SourceAdapterContract):
    """O adaptador de referência, pela suíte pública — exatamente como o
    adotante usaria com o dele."""

    @pytest.fixture
    def adapter(self):
        return ReferenceAdapter()

    @pytest.fixture
    def adapter_settings(self, reference_settings):
        return reference_settings

    @pytest.fixture
    def contract_spark(self, spark):
        """Reaproveita a SparkSession da suíte, em vez de criar outra."""
        return spark


class TestAdaptadorDeCsv(SourceAdapterContract):
    """Origem de natureza diferente: arquivo em disco, tudo como texto. É o que
    mostra que o kit testa o contrato e não a implementação do primeiro."""

    @pytest.fixture
    def adapter(self):
        return CsvFilesAdapter()

    @pytest.fixture
    def adapter_settings(self, csv_settings):
        return csv_settings

    @pytest.fixture
    def contract_spark(self, spark):
        return spark


# ---------------------------------------------------------------------------
# Camada 2: adaptadores quebrados de propósito, um por ponto do contrato
# ---------------------------------------------------------------------------

# Esquema explícito, tudo texto: é o pior caso que o contrato permite entregar,
# e sem ele uma coluna propositalmente toda nula faz o Spark não inferir o tipo.
SCHEMA = StructType([StructField(c, StringType(), True) for c in _row("x")])


class _Base(SourceAdapter):
    capability = CAPABILITY_FULL_EXPORT
    rows_por_export: list[list[dict]] = []

    def _frame(self, spark, rows):
        colunas = list(SCHEMA.fieldNames())
        return spark.createDataFrame(
            [tuple(r.get(c) for c in colunas) for r in rows], schema=SCHEMA
        )

    def fetch_exports(self, spark, settings):
        for i, rows in enumerate(self.rows_por_export):
            yield Export(frame=self._frame(spark, rows), source=f"memoria://{i}")


class SemCampoObrigatorio(_Base):
    def fetch_exports(self, spark, settings):
        rows = [{k: v for k, v in _row("CH1").items() if k != "site"}]
        yield Export(frame=spark.createDataFrame(rows), source="memoria://sem-site")


class ValorNaoConversivel(_Base):
    rows_por_export = [[_row("CH1", opened_at="ontem de manhã")]]


class SemDataDeReferencia(_Base):
    rows_por_export = [[_row("CH1", export_date=None)]]


class DataDeReferenciaMisturada(_Base):
    rows_por_export = [[_row("CH1", export_date=JAN), _row("CH2", export_date=FEV)]]


class FullExportQueEntregaParcial(_Base):
    """Declara a base inteira e entrega só o que mudou — o caso que não dá erro
    nenhum e produz edição reconstruída errada meses depois."""

    rows_por_export = [
        [_row("CH1", JAN), _row("CH2", JAN)],
        [_row("CH2", FEV)],  # CH1 sumiu
    ]


class IncrementalHonesto(_Base):
    """As mesmas entregas parciais, declaradas como o que são."""

    capability = CAPABILITY_INCREMENTAL
    rows_por_export = FullExportQueEntregaParcial.rows_por_export


class LeituraNaoIdempotente(_Base):
    def __init__(self):
        self.leituras = 0

    def fetch_exports(self, spark, settings):
        self.leituras += 1
        rows = [_row("CH1", status=f"Resolvido-{self.leituras}")]
        yield Export(frame=self._frame(spark, rows), source="memoria://0")


class NaoEntregaNada(_Base):
    def fetch_exports(self, spark, settings):
        return iter(())


def _amostras(adapter, spark, settings):
    return collect_exports(adapter, spark, settings)


def test_reprova_campo_obrigatorio_ausente(spark, settings):
    with pytest.raises(AdapterContractViolation) as err:
        check_required_fields(_amostras(SemCampoObrigatorio(), spark, settings))
    msg = str(err.value)
    assert "site" in msg
    assert "Campo ausente não é campo nulo" in msg  # diz o que o contrato exige


def test_reprova_valor_nao_conversivel(spark, settings):
    """No Spark 4 (modo ANSI) `to_timestamp('ontem de manhã')` LEVANTA, e o
    pipeline para no meio da silver sem dizer qual adaptador nem qual valor.
    Parar é o certo (ADR 0001); o que o kit acrescenta é descobrir antes."""
    with pytest.raises(AdapterContractViolation) as err:
        check_convertible_values(_amostras(ValorNaoConversivel(), spark, settings), spark)
    msg = str(err.value)
    assert "opened_at" in msg
    assert "ontem de manhã" in msg  # mostra o valor culpado
    assert "o pipeline para" in msg


def test_reprova_data_de_referencia_ausente(spark, settings):
    with pytest.raises(AdapterContractViolation) as err:
        check_reference_date(_amostras(SemDataDeReferencia(), spark, settings))
    assert "export_date" in str(err.value)


def test_reprova_data_de_referencia_misturada(spark, settings):
    """Duas datas na mesma entrega são dois retratos misturados."""
    with pytest.raises(AdapterContractViolation) as err:
        check_reference_date(_amostras(DataDeReferenciaMisturada(), spark, settings))
    msg = str(err.value)
    assert "IGUAL em todas as linhas" in msg
    assert "um Export por instante" in msg  # diz o que fazer


def test_reprova_full_export_que_entrega_parcial(spark, settings):
    """A verificação que mais justifica o kit: isto não quebra o pipeline."""
    adapter = FullExportQueEntregaParcial()
    with pytest.raises(AdapterContractViolation) as err:
        check_declared_capability(adapter, _amostras(adapter, spark, settings))
    msg = str(err.value)
    assert "CH1" in msg                      # qual chamado sumiu
    assert "edição reconstruída errada" in msg
    assert "CAPABILITY_INCREMENTAL" in msg   # diz como corrigir


def test_aprova_as_mesmas_entregas_declaradas_como_incrementais(spark, settings):
    """A entrega parcial não é o defeito — declará-la como completa é."""
    adapter = IncrementalHonesto()
    check_declared_capability(adapter, _amostras(adapter, spark, settings))


def test_reprova_leitura_nao_idempotente(spark, settings):
    adapter = LeituraNaoIdempotente()
    with pytest.raises(AdapterContractViolation) as err:
        check_idempotent_read(adapter, spark, settings)
    msg = str(err.value)
    assert "idempotente" in msg
    assert "status" in msg  # qual campo mudou entre as leituras


def test_reprova_adaptador_que_nao_entrega_nada(spark, settings):
    with pytest.raises(AdapterContractViolation) as err:
        check_required_fields(_amostras(NaoEntregaNada(), spark, settings))
    assert "pelo menos UMA entrega" in str(err.value)


# ---------------------------------------------------------------------------
# O kit como pacote
# ---------------------------------------------------------------------------

def test_o_kit_e_importavel_do_pacote_instalado():
    """Critério do ticket: não é código de teste interno do repositório."""
    import importlib

    mod = importlib.import_module("servicedesk_pipeline.adapters.contract_kit")
    assert hasattr(mod, "SourceAdapterContract")
    assert "tests" not in mod.__file__.replace("\\", "/").split("/")


def test_a_suite_cobre_os_pontos_do_contrato():
    testes = {m for m in dir(SourceAdapterContract) if m.startswith("test_")}
    assert testes == {
        "test_entrega_pelo_menos_um_export",
        "test_traz_todos_os_campos_obrigatorios",
        "test_valores_conversiveis_para_os_tipos_do_contrato",
        "test_data_de_referencia_presente_e_coerente",
        "test_capacidade_declarada_bate_com_o_comportamento",
        "test_leitura_e_idempotente",
    }


def test_fixtures_nao_sobrescritas_falham_dizendo_o_que_fazer():
    """Quem herda sem apontar o adaptador precisa de instrução, não de
    AttributeError."""
    with pytest.raises(NotImplementedError) as err:
        SourceAdapterContract.adapter.__wrapped__(SourceAdapterContract())
    assert "adapter" in str(err.value)


def test_os_tipos_do_contrato_cobrem_os_campos_obrigatorios():
    """FIELD_TYPES e REQUIRED_FIELDS têm que andar juntos, ou o kit deixa de
    verificar um campo em silêncio."""
    from servicedesk_pipeline.adapters.base import FIELD_TYPES, REQUIRED_FIELDS

    assert set(FIELD_TYPES) == set(REQUIRED_FIELDS)
