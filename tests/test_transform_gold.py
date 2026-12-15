"""Testes das marts gold (marts por ciclo + window functions)."""
from __future__ import annotations

from servicedesk_pipeline.transform_gold import build_gold


def test_marts_existem(silver_sample):
    models = build_gold(silver_sample)
    assert set(models) == {
        "fact_tickets", "mart_cycle_kpi", "mart_technician_productivity",
        "mart_category_sla", "mart_daily_volume",
    }


def test_fato_tem_grao_de_ticket_e_colunas_de_backlog(silver_sample):
    silver = silver_sample
    fato = build_gold(silver)["fact_tickets"]
    assert fato.count() == silver.count()
    assert {"cycle", "reference_date", "age_hours", "breached_backlog"} <= set(fato.columns)


def test_backlog_estourado_mede_contra_data_de_referencia(silver_sample):
    fato = build_gold(silver_sample)["fact_tickets"]
    por_id = {r["ticket_id"]: r for r in fato.collect()}
    assert por_id["CH5"]["breached_backlog"] is True    # ~360h > 24h
    assert por_id["CH6"]["breached_backlog"] is False   # ~13h <= 24h
    assert por_id["CH6"]["age_hours"] is not None
    # encerrados não são backlog
    assert por_id["CH1"]["breached_backlog"] is False
    assert por_id["CH1"]["age_hours"] is None


def test_kpi_ciclo_uma_linha_por_competencia(silver_sample):
    kpi = build_gold(silver_sample)["mart_cycle_kpi"]
    por_ciclo = {r["cycle"]: r for r in kpi.collect()}
    assert set(por_ciclo) == {"2026-03", "2026-04"}
    marco = por_ciclo["2026-03"]
    assert marco["total_tickets"] == 4
    assert marco["resolved"] == 3
    assert marco["cancelled"] == 1
    assert marco["backlog"] == 0
    abril = por_ciclo["2026-04"]
    assert abril["total_tickets"] == 3
    assert abril["backlog"] == 2
    assert abril["breached_backlog"] == 1


def test_cancelados_fora_do_universo_do_sla(silver_sample):
    kpi = build_gold(silver_sample)["mart_cycle_kpi"]
    marco = {r["cycle"]: r for r in kpi.collect()}["2026-03"]
    # 3 resolvidos: CH1 dentro, CH2 fora, CH3 dentro -> 66.7%. Se o cancelado
    # CH4 entrasse no denominador como "fora", daria 50%.
    assert abs(float(marco["pct_within_sla"]) - 66.7) < 0.1


def test_produtividade_rankeia_dentro_do_ciclo(silver_sample):
    mart = build_gold(silver_sample)["mart_technician_productivity"]
    por_chave = {(r["cycle"], r["technician_id"]): r for r in mart.collect()}
    # março: T100 resolveu 2, T101 resolveu 1
    assert por_chave[("2026-03", "T100")]["resolved"] == 2
    assert por_chave[("2026-03", "T100")]["rank_volume"] == 1
    assert por_chave[("2026-03", "T101")]["rank_volume"] == 2
    # abril: T100 resolveu 1, T101 nenhum — ranking é por ciclo, não global
    assert por_chave[("2026-04", "T100")]["rank_volume"] == 1


def test_sla_categoria_participacao_soma_100_por_ciclo(silver_sample):
    mart = build_gold(silver_sample)["mart_category_sla"]
    somas: dict[str, float] = {}
    for r in mart.collect():
        somas[r["cycle"]] = somas.get(r["cycle"], 0.0) + float(r["pct_of_cycle_volume"])
    for ciclo, total in somas.items():
        assert abs(total - 100.0) < 0.5, ciclo  # tolerância de arredondamento


def test_volume_diario_tem_media_movel(silver_sample):
    mart = build_gold(silver_sample)["mart_daily_volume"]
    assert "moving_avg_7d" in mart.columns
    # dias distintos: 01/mar, 02/abr, 15/abr, 30/abr
    assert mart.count() == 4
