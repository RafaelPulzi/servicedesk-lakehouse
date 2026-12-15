"""Dashboard de chamados de Service Desk (Streamlit) — **EXEMPLO, não produto**.

Este painel existe por dois motivos, e nenhum deles é "ser o dashboard do
projeto":

  1. **Demonstrar que o contrato público basta.** Ele lê apenas `fact_tickets` e
     as marts núcleo, pelos nomes de docs/contracts/fact-tickets.md — nada da
     silver, nada marcado como detalhe interno. Se ele precisasse espiar o
     interior do pipeline, o contrato não seria suficiente para construir uma
     camada de consumo, e isso seria um defeito do contrato.
  2. **Ser substituível.** Layout, quais gráficos e que cortes vão divergir do
     gosto de cada operação, e devem mesmo. Não há promessa de estabilidade
     sobre este arquivo.

Por isso ele também não tem **nenhum literal de interface**: todo o texto vem do
dicionário de locale (`locale_pt_br.py`), e quem adota em outro idioma troca só
aquele arquivo. `tests/test_dashboard_example.py` garante as duas coisas.

Lê do PostgreSQL (camada de consumo); se o banco não estiver disponível, cai
para os Parquet/Delta da gold no sistema de arquivos — assim o painel sobe mesmo
sem Postgres.

Execução:
    streamlit run dashboard/app.py
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import streamlit as st

# Permite importar o pacote quando rodado via `streamlit run`.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from servicedesk_pipeline.config import load_settings  # noqa: E402
from servicedesk_pipeline.contract import CORE_MARTS  # noqa: E402

from locale_pt_br import UNKNOWN, column_labels, status_label, t  # noqa: E402

# Os nomes que este painel consome são os do contrato público, e só eles.
FACT = "fact_tickets"
MART_CYCLE_KPI, MART_TECHNICIAN, MART_CATEGORY, MART_DAILY = CORE_MARTS

st.set_page_config(page_title=t("page.title"), layout="wide", page_icon="🛠️")
SETTINGS = load_settings()


@st.cache_data(ttl=300)
def load_table(name: str) -> pd.DataFrame:
    """Carrega uma tabela gold do Postgres; se falhar, lê os arquivos direto."""
    if SETTINGS.pg_enabled:
        try:
            from sqlalchemy import create_engine

            engine = create_engine(SETTINGS.pg_url)
            schema = SETTINGS.pg["schema"]
            df = pd.read_sql_table(name, engine, schema=schema)
            engine.dispose()
            return df
        except Exception as exc:  # noqa: BLE001
            st.sidebar.warning(t("sidebar.postgres_down", erro=exc))

    path = SETTINGS.table_path("gold", name)
    # Leitura via pandas/pyarrow (parquet). Para Delta, use delta-rs/connector.
    return pd.read_parquet(path)


def show_table(df: pd.DataFrame) -> None:
    """Exibe uma tabela com os cabeçalhos traduzidos pelo locale."""
    st.dataframe(
        df.rename(columns=column_labels(df.columns)),
        use_container_width=True,
        hide_index=True,
    )


def pct(valor) -> str:
    return UNKNOWN if pd.isna(valor) else t("kpi.percent", valor=valor)


st.title(t("app.title"))
st.caption(t("app.caption"))
st.info(t("app.example_banner"))

ANCORA_POR_ENCERRAMENTO = SETTINGS.cycle_anchor_column == "closed_at"

try:
    kpis = load_table(MART_CYCLE_KPI).sort_values("cycle")

    # Sob âncora de encerramento, chamado ainda aberto não tem competência: a
    # mart traz uma linha de ciclo nulo com todo o backlog. Ela é separada do
    # seletor, mas NUNCA escondida — omitir o backlog em silêncio é o erro que
    # o ADR 0001 existe para evitar.
    sem_competencia = kpis[kpis["cycle"].isna()]
    kpis = kpis[kpis["cycle"].notna()]

    ciclos = list(kpis["cycle"])
    ciclo = st.sidebar.selectbox(t("sidebar.cycle"), ciclos, index=len(ciclos) - 1)
    st.sidebar.caption(
        t("sidebar.anchor_closed" if ANCORA_POR_ENCERRAMENTO else "sidebar.anchor_opened")
    )

    if not sem_competencia.empty:
        st.warning(t("warn.no_cycle", total=int(sem_competencia["total_tickets"].sum())))

    kpi = kpis[kpis["cycle"] == ciclo].iloc[0]

    c1, c2, c3, c4, c5, c6, c7 = st.columns(7)
    c1.metric(t("kpi.total"), f"{int(kpi['total_tickets']):,}".replace(",", "."))
    c2.metric(t("kpi.backlog"), int(kpi["backlog"]))
    c3.metric(
        t("kpi.breached"), int(kpi["breached_backlog"]), help=t("kpi.breached.help")
    )
    c4.metric(
        t("kpi.within_sla"), pct(kpi["pct_within_sla"]), help=t("kpi.within_sla.help")
    )
    c5.metric(
        t("kpi.first_response"),
        pct(kpi["pct_within_first_response_sla"]),
        help=t("kpi.first_response.help"),
    )
    c6.metric(
        t("kpi.satisfaction"),
        UNKNOWN
        if pd.isna(kpi["avg_satisfaction"])
        else t("kpi.satisfaction.value", valor=kpi["avg_satisfaction"]),
    )
    c7.metric(t("kpi.reopen_rate"), pct(kpi["reopen_rate_pct"]))

    col_a, col_b = st.columns(2)
    with col_a:
        st.subheader(t("section.evolution"))
        evolucao = kpis.set_index("cycle")[
            ["total_tickets", "resolved", "backlog", "breached_backlog"]
        ]
        st.line_chart(evolucao.rename(columns=column_labels(evolucao.columns)))
    with col_b:
        st.subheader(t("section.daily_volume", ciclo=ciclo))
        vol = load_table(MART_DAILY)
        vol["opened_date"] = vol["opened_date"].astype(str)
        vol_ciclo = vol[vol["opened_date"].str.startswith(ciclo)].sort_values("opened_date")
        serie = vol_ciclo.set_index("opened_date")[["total_tickets", "moving_avg_7d"]]
        st.line_chart(serie.rename(columns=column_labels(serie.columns)))

    col_c, col_d = st.columns(2)
    with col_c:
        st.subheader(t("section.category_sla", ciclo=ciclo))
        sla = load_table(MART_CATEGORY)
        show_table(sla[sla["cycle"] == ciclo].drop(columns=["cycle"]))
    with col_d:
        st.subheader(t("section.technicians", ciclo=ciclo))
        tech = load_table(MART_TECHNICIAN)
        show_table(
            tech[tech["cycle"] == ciclo]
            .sort_values("rank_volume")
            .drop(columns=["cycle"])
            .head(10)
        )

    st.subheader(t("section.breached", ciclo=ciclo))
    fato = load_table(FACT)
    estourados = fato[
        (fato["cycle"] == ciclo) & (fato["breached_backlog"] == True)  # noqa: E712
    ][
        ["ticket_id", "opened_at", "status", "category", "priority",
         "technician_name", "sla_hours", "age_hours"]
    ].sort_values("age_hours", ascending=False)
    # O fato guarda o código canônico; o rótulo em pt-BR é apresentação e vem
    # do dicionário de locale.
    estourados = estourados.assign(status=estourados["status"].map(status_label))
    if estourados.empty:
        st.success(t("section.breached.empty"))
    else:
        show_table(estourados)
except Exception as exc:  # noqa: BLE001
    st.error(t("error.no_gold", erro=exc))
