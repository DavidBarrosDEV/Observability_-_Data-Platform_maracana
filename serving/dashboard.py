"""dashboard.py — Streamlit dashboard near real-time.

Painéis:
  1. CCV por Região (barras)
  2. Rebuffering Ratio rolling 5min por CDN (linha) + alerta cdn-b
  3. Alerta visual CDN-B degradada (vermelho se ativa)
  4. Tabela de impacto comercial por marker SCTE-35
  5. Distribuição de network_type (F6 — schema evolution)
"""
from __future__ import annotations

import json
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import streamlit as st

st.set_page_config(
    page_title="Operação Maracanã — Analytics",
    page_icon="⚽",
    layout="wide",
    initial_sidebar_state="expanded",
)

try:
    import plotly.express as px
    import plotly.graph_objects as go
    _HAS_PLOTLY = True
except ImportError:
    _HAS_PLOTLY = False

try:
    import pyarrow.parquet as pq
    _HAS_ARROW = True
except ImportError:
    _HAS_ARROW = False

try:
    import pandas as pd
    _HAS_PANDAS = True
except ImportError:
    _HAS_PANDAS = False
    st.error("pandas não instalado. `pip install pandas`")
    st.stop()

from pipeline.settings import CFG

_GOLD = Path(CFG["gold_dir"])
_SILVER = Path(CFG["silver_dir"])
_RAW = Path(CFG["raw_dir"])


# ── Data loaders ────────────────────────────────────────────────────────────

@st.cache_data(ttl=30)
def load_parquet_dir(directory: str) -> pd.DataFrame:
    d = Path(directory)
    if not d.exists():
        return pd.DataFrame()
    dfs = []
    if _HAS_ARROW:
        for f in sorted(d.rglob("*.parquet")):
            try:
                dfs.append(pd.read_parquet(f))
            except Exception:
                pass
    if not dfs:
        for f in sorted(d.rglob("*.csv")):
            try:
                dfs.append(pd.read_csv(f))
            except Exception:
                pass
    return pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()


@st.cache_data(ttl=30)
def load_raw_events_sample(n: int = 50_000) -> pd.DataFrame:
    path = _RAW / "player_events.jsonl"
    if not path.exists():
        return pd.DataFrame()
    rows = []
    with path.open("r", encoding="utf-8") as f:
        for i, line in enumerate(f):
            if i >= n:
                break
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    if "timestamp" in df.columns:
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
        df["minute"] = df["timestamp"].dt.floor("min")
    return df


# ── Sidebar ─────────────────────────────────────────────────────────────────

st.sidebar.title("Operação Maracanã")
st.sidebar.markdown("**Telemetria de Audiência — Final do Brasileirão 2026**")
st.sidebar.markdown("---")
auto_refresh = st.sidebar.checkbox("Auto-refresh (30s)", value=False)
if auto_refresh:
    time.sleep(30)
    st.rerun()

source_label = "Gold ✅" if (_GOLD / "gold_sessions").exists() else "Silver ⚡ (Gold pendente)"
st.sidebar.markdown(f"**Fonte:** {source_label}")
st.sidebar.markdown(f"**Atualizado:** {datetime.now(tz=timezone.utc).strftime('%H:%M:%S UTC')}")

# ── Header ──────────────────────────────────────────────────────────────────

st.title("⚽ Operação Maracanã — Analytics Dashboard")
st.markdown("Final do Brasileirão 2026 | Telemetria near real-time + batch Gold")

# ── CDN-B Alert ─────────────────────────────────────────────────────────────

sessions_df = load_parquet_dir(str(_GOLD / "gold_sessions"))
if sessions_df.empty:
    sessions_df = load_parquet_dir(str(_SILVER / "session_metrics"))

cdn_b_alert = False
if not sessions_df.empty and "cdn" in sessions_df.columns:
    cdn_b = sessions_df[sessions_df["cdn"] == "cdn-b"]
    if not cdn_b.empty and "error_rate" in cdn_b.columns:
        avg_er = cdn_b["error_rate"].mean()
        if avg_er > 0.05:
            cdn_b_alert = True
            st.error(f"🚨 **ALERTA CDN-B DEGRADADA** — error rate médio: {avg_er:.2%} (SLO: < 5%)")
        else:
            st.success(f"✅ CDN-B operacional — error rate: {avg_er:.2%}")

col1, col2, col3, col4 = st.columns(4)
with col1:
    total_sessions = len(sessions_df) if not sessions_df.empty else 0
    st.metric("Sessões (Gold)", f"{total_sessions:,}")
with col2:
    if not sessions_df.empty and "avg_bitrate_kbps" in sessions_df.columns:
        avg_br = sessions_df["avg_bitrate_kbps"].mean()
        st.metric("Avg Bitrate", f"{avg_br:.0f} kbps")
    else:
        st.metric("Avg Bitrate", "N/A")
with col3:
    if not sessions_df.empty and "rebuffering_ratio" in sessions_df.columns:
        avg_rb = sessions_df["rebuffering_ratio"].mean()
        st.metric("Rebuffering Ratio", f"{avg_rb:.2%}")
    else:
        st.metric("Rebuffering Ratio", "N/A")
with col4:
    if not sessions_df.empty and "error_rate" in sessions_df.columns:
        avg_er_total = sessions_df["error_rate"].mean()
        st.metric("Error Rate (global)", f"{avg_er_total:.2%}")
    else:
        st.metric("Error Rate (global)", "N/A")

st.markdown("---")

# ── Painel 1: CCV por Região ─────────────────────────────────────────────────

st.subheader("1. Concurrent Viewers (CCV) por Região")

ccv_df = load_parquet_dir(str(_GOLD / "gold_ccv_per_minute"))
if ccv_df.empty:
    ccv_df = load_parquet_dir(str(_SILVER / "ccv_by_window"))

if not ccv_df.empty and "region" in ccv_df.columns and "ccv" in ccv_df.columns:
    by_region = ccv_df.groupby("region")["ccv"].sum().reset_index().sort_values("ccv", ascending=False)
    if _HAS_PLOTLY:
        fig = px.bar(
            by_region, x="region", y="ccv",
            color="region", title="CCV Total por Região",
            labels={"region": "Região", "ccv": "Concurrent Viewers"},
            color_discrete_sequence=px.colors.qualitative.Set2,
        )
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.bar_chart(by_region.set_index("region"))
else:
    st.info("Dados de CCV não disponíveis. Execute `make pipeline`.")

# ── Painel 2: Rebuffering Ratio por CDN (rolling 5min) ──────────────────────

st.subheader("2. Rebuffering Ratio Rolling 5min por CDN")

if not sessions_df.empty and "cdn" in sessions_df.columns and "rebuffering_ratio" in sessions_df.columns:
    by_cdn = sessions_df.groupby("cdn")["rebuffering_ratio"].agg(["mean", "median", "count"]).reset_index()
    by_cdn.columns = ["cdn", "avg_rebuf", "median_rebuf", "sessions"]

    if _HAS_PLOTLY:
        fig2 = go.Figure()
        colors = {"cdn-a": "#2ecc71", "cdn-b": "#e74c3c", "cdn-c": "#3498db"}
        for _, row in by_cdn.iterrows():
            cdn_name = row["cdn"]
            color = colors.get(str(cdn_name), "#95a5a6")
            fig2.add_trace(go.Bar(
                name=str(cdn_name),
                x=[cdn_name],
                y=[row["avg_rebuf"]],
                marker_color=color,
                text=[f"{row['avg_rebuf']:.2%}"],
                textposition="outside",
            ))
        fig2.add_hline(y=0.10, line_dash="dash", line_color="red", annotation_text="SLO 10%")
        fig2.update_layout(title="Rebuffering Ratio Médio por CDN", yaxis_tickformat=".1%", barmode="group")
        st.plotly_chart(fig2, use_container_width=True)
    else:
        st.bar_chart(by_cdn.set_index("cdn")["avg_rebuf"])

    st.dataframe(by_cdn.style.format({"avg_rebuf": "{:.2%}", "median_rebuf": "{:.2%}"}), use_container_width=True)
else:
    st.info("Dados de sessão não disponíveis.")

# ── Painel 3: Impacto Comercial por Marker SCTE-35 ──────────────────────────

st.subheader("3. Impacto Comercial por Marker SCTE-35")

ad_df = load_parquet_dir(str(_GOLD / "gold_ad_impact"))
if not ad_df.empty:
    display_cols = [c for c in [
        "marker_wallclock", "break_type", "duration_s",
        "total_impressions", "distinct_advertisers",
        "total_revenue_cpm_brl", "avg_cpm_brl"
    ] if c in ad_df.columns]

    if display_cols:
        show_df = ad_df[display_cols].sort_values("total_revenue_cpm_brl", ascending=False) if "total_revenue_cpm_brl" in display_cols else ad_df[display_cols]
        fmt = {}
        if "total_revenue_cpm_brl" in show_df.columns:
            fmt["total_revenue_cpm_brl"] = "R$ {:.2f}"
        if "avg_cpm_brl" in show_df.columns:
            fmt["avg_cpm_brl"] = "R$ {:.2f}"
        st.dataframe(show_df.style.format(fmt), use_container_width=True)

        if _HAS_PLOTLY and "total_revenue_cpm_brl" in ad_df.columns and "break_type" in ad_df.columns:
            fig3 = px.bar(
                ad_df.sort_values("total_revenue_cpm_brl", ascending=True).tail(10),
                x="total_revenue_cpm_brl", y="break_type",
                orientation="h",
                title="Revenue por Tipo de Break SCTE-35",
                labels={"total_revenue_cpm_brl": "Revenue CPM (R$)", "break_type": "Tipo"},
                color="break_type",
            )
            st.plotly_chart(fig3, use_container_width=True)
else:
    st.info("Dados de impacto comercial não disponíveis. Execute `make gold`.")

# ── Painel 4: Network Type Distribution (F6 — Schema Evolution) ─────────────

st.subheader("4. Network Type Distribution (F6 — Schema Evolution)")

nt_df = load_parquet_dir(str(_GOLD / "gold_network_type"))
if nt_df.empty:
    # Fallback: lê diretamente dos dados raw (sample)
    raw_events = load_raw_events_sample(n=10_000)
    if not raw_events.empty and "network_type" in raw_events.columns:
        nt_counts = raw_events["network_type"].fillna("N/A (v1)").value_counts().reset_index()
        nt_counts.columns = ["network_type", "count"]
        if _HAS_PLOTLY:
            fig4 = px.pie(nt_counts, names="network_type", values="count",
                          title="Distribuição Network Type (eventos v2 = 0.5% do total)")
            st.plotly_chart(fig4, use_container_width=True)
        st.caption("Dados raw (amostra). v2 = campo network_type presente; N/A = evento v1 sem o campo.")
    else:
        st.info("Dados de network_type não disponíveis (apenas eventos v2 ~0.5% têm esse campo).")
else:
    if "network_type" in nt_df.columns and "event_count" in nt_df.columns:
        by_nt = nt_df.groupby("network_type")["event_count"].sum().reset_index()
        if _HAS_PLOTLY:
            fig4 = px.pie(by_nt, names="network_type", values="event_count",
                          title="Distribuição Network Type (Gold — F6 Schema Evolution)")
            st.plotly_chart(fig4, use_container_width=True)

# ── Painel 5: Timeline CCV ───────────────────────────────────────────────────

st.subheader("5. CCV ao Longo do Tempo")

if not ccv_df.empty and "window_start" in ccv_df.columns and "ccv" in ccv_df.columns:
    ccv_time = ccv_df.copy()
    ccv_time["window_start"] = pd.to_datetime(ccv_time["window_start"], utc=True, errors="coerce")
    ccv_time = ccv_time.dropna(subset=["window_start"])
    total_by_time = ccv_time.groupby("window_start")["ccv"].sum().reset_index().sort_values("window_start")

    if not total_by_time.empty and _HAS_PLOTLY:
        fig5 = px.line(
            total_by_time, x="window_start", y="ccv",
            title="CCV Total ao Longo do Tempo (1 ponto = 1 min)",
            labels={"window_start": "Horário", "ccv": "Concurrent Viewers"},
        )
        # Marca janela de degradação cdn-b
        event_start = pd.Timestamp("2026-05-20T21:45:00", tz="UTC")
        deg_start = event_start + pd.Timedelta(minutes=60)
        deg_end = event_start + pd.Timedelta(minutes=75)
        fig5.add_vrect(x0=deg_start, x1=deg_end, fillcolor="red", opacity=0.15,
                       annotation_text="CDN-B Degradação", annotation_position="top left")
        st.plotly_chart(fig5, use_container_width=True)
    elif not total_by_time.empty:
        st.line_chart(total_by_time.set_index("window_start")["ccv"])

st.markdown("---")
st.caption(f"Dados gerados com seed=42 | Operação Maracanã v1.0 | {datetime.now(tz=timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}")
