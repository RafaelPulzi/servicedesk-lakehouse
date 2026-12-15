"""Fixtures de teste: SparkSession local e Settings em modo Parquet.

Os testes rodam em Parquet (sem dependência do JAR do Delta), o que os torna
hermeticos e rápidos no CI. A lógica de transformação é a mesma em Delta.
"""
from __future__ import annotations

import pytest

from servicedesk_pipeline.config import load_settings
from servicedesk_pipeline.transform_silver import clean


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    sess = (
        SparkSession.builder.appName("tests")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "America/Sao_Paulo")
        .getOrCreate()
    )
    sess.sparkContext.setLogLevel("ERROR")
    yield sess
    sess.stop()


@pytest.fixture(scope="session")
def settings():
    s = load_settings()
    # Garante que os testes não dependam de Delta nem de S3.
    s.raw["storage"]["table_format"] = "parquet"
    s.raw["storage"]["backend"] = "local"
    return s


# ---------------------------------------------------------------------------
# Silver de amostra: duas competências, com chamado dentro e fora do SLA, backlog
# estourado e não estourado, cancelado e reaberto. Mora aqui porque os testes de
# gold E os de contrato público precisam de um fato representativo — importar um
# módulo de teste de dentro de outro resolveria, mas acopla um ao outro.
# ---------------------------------------------------------------------------
def _row(**overrides) -> dict:
    base = {
        "ticket_id": "CH0", "opened_at": "2026-03-01T09:00:00",
        "closed_at": "2026-03-01T11:00:00", "channel": "Portal",
        "category": "Rede", "priority": "Média", "technician_id": "T100",
        "technician_name": "T100", "requester_id": "U1", "site": "SP",
        "status": "Resolvido", "first_response_minutes": 5,
        "resolution_minutes": 120, "satisfaction_score": 5, "reopened": False,
        "export_date": "2026-04-30T23:59:59", "_ingested_at": "2026-05-01T00:00:00",
    }
    base.update(overrides)
    return base


def _build_silver(spark, settings):
    rows = [
        # ----- competência 2026-03 -----
        # dentro do SLA (Crítica: 2h <= 4h)
        _row(ticket_id="CH1", priority="Crítica", technician_id="T100",
             technician_name="T100", resolution_minutes=120),
        # fora do SLA (Crítica: 10h > 4h), reaberto
        _row(ticket_id="CH2", priority="Crítica", technician_id="T100",
             technician_name="T100", closed_at="2026-03-01T19:00:00",
             resolution_minutes=600, satisfaction_score=4, reopened=True),
        # dentro do SLA (Média: 2h <= 24h)
        _row(ticket_id="CH3", category="Software", technician_id="T101",
             technician_name="T101", satisfaction_score=3),
        # cancelado: conta no volume, fora das métricas de SLA/satisfação
        _row(ticket_id="CH4", status="Cancelado", technician_id="T101",
             technician_name="T101", resolution_minutes=None,
             satisfaction_score=None),
        # ----- competência 2026-04 -----
        # aberto há ~360h (desde 15/abr até a referência 30/abr): estourou a Média (24h)
        _row(ticket_id="CH5", opened_at="2026-04-15T12:00:00", status="Aberto",
             closed_at=None, first_response_minutes=None,
             resolution_minutes=None, satisfaction_score=None,
             technician_id="T101", technician_name="T101"),
        # aberto há ~12h (30/abr 11:00 -> 23:59): ainda dentro do prazo da Média
        _row(ticket_id="CH6", opened_at="2026-04-30T11:00:00", status="Aberto",
             closed_at=None, first_response_minutes=None,
             resolution_minutes=None, satisfaction_score=None,
             technician_id="T100", technician_name="T100"),
        # resolvido dentro do SLA em abril
        _row(ticket_id="CH7", opened_at="2026-04-02T09:00:00",
             closed_at="2026-04-02T10:00:00", resolution_minutes=60,
             technician_id="T100", technician_name="T100"),
    ]
    return clean(spark.createDataFrame(rows), settings)


@pytest.fixture(scope="session")
def silver_sample(spark, settings):
    return _build_silver(spark, settings)
