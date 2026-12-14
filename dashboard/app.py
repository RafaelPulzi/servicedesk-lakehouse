"""Dashboard de chamados de Service Desk (Streamlit).

Lê as tabelas da camada gold. Por padrão lê do PostgreSQL (camada de consumo);
se o banco não estiver disponível, cai para a leitura direta dos Parquet/Delta
da gold no sistema de arquivos — assim o dashboard sobe mesmo sem Postgres.

O painel é por **ciclo** (mês de competência), como o relatório gerencial que
ele substitui. A âncora da competência — abertura ou encerramento — vem da
configuração e muda o que o painel diz sobre backlog. Ver GLOSSARY.md.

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

from locale_pt_br import status_label  # noqa: E402

st.set_page_config(page_title="Service Desk — Painel", layout="wide", page_icon="🛠️")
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
            st.sidebar.warning(f"Postgres indisponível ({exc}); lendo arquivos gold.")

    path = SETTINGS.table_path("gold", name)
    # Leitura via pandas/pyarrow (parquet). Para Delta, use delta-rs/connector.
    return pd.read_parquet(path)


st.title("🛠️ Painel de Chamados — Service Desk")
st.caption(
    "Relatório gerencial automatizado pelo pipeline lakehouse "
    "(bronze → silver → gold). Substitui a consolidação manual em planilhas."
)

ANCORA_POR_ENCERRAMENTO = SETTINGS.cycle_anchor_column == "closed_at"

try:
    kpis = load_table("mart_cycle_kpi").sort_values("cycle")

    # Sob âncora de encerramento, chamado ainda aberto não tem competência: a
    # mart traz uma linha de ciclo nulo com todo o backlog. Ela é separada do
    # seletor, mas NUNCA escondida — omitir o backlog em silêncio é o erro que
    # o ADR 0001 existe para evitar.
    sem_competencia = kpis[kpis["cycle"].isna()]
    kpis = kpis[kpis["cycle"].notna()]

    ciclos = list(kpis["cycle"])
    ciclo = st.sidebar.selectbox(
        "Ciclo (mês de competência)", ciclos, index=len(ciclos) - 1
    )
    if ANCORA_POR_ENCERRAMENTO:
        st.sidebar.caption(
            "Competência = mês de **encerramento** do chamado. Chamados ainda "
            "abertos não pertencem a ciclo nenhum — o backlog não é atribuível "
            "a um mês com esta âncora."
        )
    else:
        st.sidebar.caption(
            "Competência = mês de **abertura** do chamado. Chamados abertos no "
            "ciclo e resolvidos depois atualizam o relatório retroativamente."
        )

    if not sem_competencia.empty:
        fora = int(sem_competencia["total_tickets"].sum())
        st.warning(
            f"**{fora} chamado(s) sem competência** — ainda abertos, e a âncora "
            "configurada é o encerramento. Eles não entram em nenhum ciclo abaixo. "
            "Para ver o backlog por mês, use a âncora de abertura."
        )

    kpi = kpis[kpis["cycle"] == ciclo].iloc[0]

    c1, c2, c3, c4, c5, c6, c7 = st.columns(7)
    c1.metric("Chamados", f"{int(kpi['total_tickets']):,}".replace(",", "."))
    c2.metric("Backlog", int(kpi["backlog"]))
    c3.metric(
        "Backlog estourado",
        int(kpi["breached_backlog"]),
        help="Chamados ainda abertos cuja idade já passou do SLA da prioridade — onde agir primeiro.",
    )
    c4.metric(
        "Dentro do SLA",
        "—" if pd.isna(kpi["pct_within_sla"]) else f"{kpi['pct_within_sla']:.1f}%",
        help="Só chamados resolvidos; cancelados e abertos ficam fora do universo da métrica.",
    )
    c5.metric(
        "1ª resposta no prazo",
        "—"
        if pd.isna(kpi["pct_within_first_response_sla"])
        else f"{kpi['pct_within_first_response_sla']:.1f}%",
        help="Aderência ao prazo até o primeiro contato do técnico. Universo diferente do "
        "SLA de resolução: conta todo chamado com primeira resposta registrada, inclusive "
        "os ainda abertos. Vazio quando a política de SLA não declara esse prazo.",
    )
    c6.metric(
        "Satisfação média",
        "—" if pd.isna(kpi["avg_satisfaction"]) else f"{kpi['avg_satisfaction']:.2f}/5",
    )
    c7.metric(
        "Taxa de reabertura",
        "—" if pd.isna(kpi["reopen_rate_pct"]) else f"{kpi['reopen_rate_pct']:.1f}%",
    )

    col_a, col_b = st.columns(2)
    with col_a:
        st.subheader("Evolução por ciclo")
        evolucao = kpis.set_index("cycle")[
            ["total_tickets", "resolved", "backlog", "breached_backlog"]
        ]
        st.line_chart(evolucao)
    with col_b:
        st.subheader(f"Volume diário em {ciclo} (média móvel 7d)")
        vol = load_table("mart_daily_volume")
        vol["opened_date"] = vol["opened_date"].astype(str)
        vol_ciclo = vol[vol["opened_date"].str.startswith(ciclo)].sort_values("opened_date")
        st.line_chart(vol_ciclo.set_index("opened_date")[["total_tickets", "moving_avg_7d"]])

    col_c, col_d = st.columns(2)
    with col_c:
        st.subheader(f"Aderência a SLA por categoria — {ciclo}")
        sla = load_table("mart_category_sla")
        sla_ciclo = sla[sla["cycle"] == ciclo].drop(columns=["cycle"])
        st.dataframe(sla_ciclo, use_container_width=True, hide_index=True)
    with col_d:
        st.subheader(f"Produtividade por técnico — {ciclo} (top 10)")
        tech = load_table("mart_technician_productivity")
        tech_ciclo = (
            tech[tech["cycle"] == ciclo]
            .sort_values("rank_volume")
            .drop(columns=["cycle"])
            .head(10)
        )
        st.dataframe(tech_ciclo, use_container_width=True, hide_index=True)

    st.subheader(f"🔥 Backlog estourado — {ciclo}")
    fato = load_table("fact_tickets")
    estourados = fato[
        (fato["cycle"] == ciclo) & (fato["breached_backlog"] == True)  # noqa: E712
    ][
        ["ticket_id", "opened_at", "status", "category", "priority",
         "technician_name", "sla_hours", "age_hours"]
    ].sort_values("age_hours", ascending=False)
    # O fato guarda o código canônico; o rótulo em pt-BR é apresentação e vem
    # do dicionário de locale (ver locale_pt_br.py).
    estourados = estourados.assign(status=estourados["status"].map(status_label))
    if estourados.empty:
        st.success("Nenhum chamado aberto além do prazo neste ciclo. 🎉")
    else:
        st.dataframe(estourados, use_container_width=True, hide_index=True)
except Exception as exc:  # noqa: BLE001
    st.error(
        "Não foi possível carregar as tabelas gold. Rode o pipeline primeiro:\n\n"
        "`python -m servicedesk_pipeline.run_pipeline`\n\n"
        f"Detalhe: {exc}"
    )
