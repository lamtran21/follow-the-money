"""Follow the Money: AML monitoring dashboard (Streamlit).

    streamlit run src/serve/app/app.py          (from the project root)

Pages: Live feed, Incident replay, Graph, Ask the analyst, Validation.
Reads MongoDB (MONGODB_URI_READER, falls back to the local ftm-atlas container), Neo4j (NEO4J_* if
reachable, else the Parquet subgraph) and the EDA / query-result files in the repo.
"""
from __future__ import annotations

import datetime as dt
import os
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
import streamlit.components.v1 as components

sys.path.insert(0, str(Path(__file__).resolve().parent))
import dash_data as D  # noqa: E402

st.set_page_config(page_title="Follow the Money | AML monitor", page_icon=":material/account_tree:",
                   layout="wide", initial_sidebar_state="expanded")

# Categorical slots in fixed order (dataviz reference palette, light mode)
TYPE_COLORS = {"LIST_HIT": "#257de0", "GRAPH_HIT": "#f47230", "PASS_THROUGH": "#00b894"}
HOP_COLORS = {1: "#257de0", 2: "#f47230"}
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"

st.markdown("""
<style>
  .block-container {padding-top: 2.2rem; max-width: 1350px;}
  h1, h2, h3 {font-weight: 600; letter-spacing: -0.01em; color: #191919;}
  h1 {font-size: 1.75rem;}
  .kicker {color: #666; font-size: 0.85rem; text-transform: uppercase; letter-spacing: 0.08em; margin-bottom: -0.4rem;}
  .takeaway {border-left: 3px solid #257de0; padding: 0.4rem 0.9rem; background: #f6f8fb; color: #191919;
             margin: 0.4rem 0 1.0rem 0; font-size: 0.97rem;}
  div[data-testid="stMetric"] {border: 1px solid #e6e6e6; border-radius: 6px; padding: 0.7rem 0.9rem; background: #fff;}
  div[data-testid="stMetricLabel"] p {color: #666; font-size: 0.8rem; text-transform: uppercase; letter-spacing: 0.05em;}
  .src {color: #8a8a8a; font-size: 0.78rem;}
</style>""", unsafe_allow_html=True)


def header(kicker: str, title: str, takeaway: str | None = None) -> None:
    st.markdown(f'<div class="kicker">{kicker}</div>', unsafe_allow_html=True)
    st.title(title)
    if takeaway:
        st.markdown(f'<div class="takeaway">{takeaway}</div>', unsafe_allow_html=True)


def style(fig: go.Figure, height: int = 340) -> go.Figure:
    fig.update_layout(template="plotly_white", height=height, margin=dict(l=10, r=10, t=30, b=10),
                      font=dict(color=INK, size=13), legend=dict(orientation="h", y=1.1, x=0, title=None),
                      hoverlabel=dict(bgcolor="white"), bargap=0.15)
    fig.update_xaxes(showgrid=False, linecolor=GRID, title_font=dict(color=INK2))
    fig.update_yaxes(gridcolor=GRID, zeroline=False, title_font=dict(color=INK2))
    return fig


def short(a: str) -> str:
    return f"{a[:6]}…{a[-4:]}" if isinstance(a, str) and len(a) > 12 else str(a)


def source_note(text: str) -> None:
    st.markdown(f'<div class="src">Source: {text}</div>', unsafe_allow_html=True)


# ================================================================ Live feed
def page_live() -> None:
    header("Monitor", "Live alert feed")
    db = D.mongo_db()
    if db is None:
        st.warning("MongoDB is not reachable. Set MONGODB_URI_READER or start the ftm-atlas container.")
        return
    c1, c2, c3, c4 = st.columns([1.2, 1.4, 1.2, 1])
    sources = sorted(x for x in db.alerts.distinct("source") if x)
    src_sel = c1.multiselect("Source", sources, default=sources)
    types = ["LIST_HIT", "GRAPH_HIT", "PASS_THROUGH"]
    type_sel = c2.multiselect("Alert type", types, default=types)
    incl_test = c3.toggle("Include W5 test alerts", value=False,
                          help="Batch-replay alerts loaded by src/serve/backfill_alerts.py (loaded_by = w5_batch_replay)")
    refresh = c4.selectbox("Refresh", ["5s", "10s", "30s", "off"], index=1)

    match: dict = {"alert_type": {"$in": type_sel or types}}
    if src_sel:
        match["source"] = {"$in": src_sel}
    if not incl_test:
        match["loaded_by"] = {"$exists": False}

    @st.fragment(run_every=None if refresh == "off" else refresh)
    def feed() -> None:
        df = D.alerts_df(db, match)
        now = dt.datetime.now(dt.timezone.utc)
        if df.empty:
            st.info("No alerts match the filters yet. The streaming job (W4) writes to aml.alerts; "
                    "toggle 'Include W5 test alerts' to see the batch replay of Bybit day 0-1.")
            return
        last_hour = int((df.written_at >= now - dt.timedelta(hours=1)).sum()) if "written_at" in df else 0
        live = df[df.source == "live"] if "source" in df else df.iloc[0:0]
        lat = live.latency_s.dropna() if "latency_s" in live else pd.Series(dtype=float)
        i2w = df.ingest_to_write_s.dropna() if "ingest_to_write_s" in df else pd.Series(dtype=float)
        m = st.columns(6)
        m[0].metric("Alerts", f"{len(df):,}")
        m[1].metric("Written last hour", f"{last_hour:,}")
        m[2].metric("Wallets alerted", f"{df.address.nunique():,}")
        m[3].metric("Latency p50 (live)", f"{lat.quantile(.5):.2f} s" if len(lat) else "n/a",
                    help="written_at minus event_time, live source only (replays carry historical event times)")
        m[4].metric("Latency p95 (live)", f"{lat.quantile(.95):.2f} s" if len(lat) else "n/a")
        m[5].metric("Ingest to write p50 / p95", f"{i2w.quantile(.5):.2f} / {i2w.quantile(.95):.2f} s" if len(i2w) else "n/a",
                    help="written_at minus Kafka ingest time, all sources")

        left, right = st.columns([2.2, 1])
        with left:
            win = list(db.alerts.aggregate([{"$match": match}] + D.q6_pipeline()[1:]))
            w = pd.DataFrame(win)
            if not w.empty:
                fig = px.bar(w, x="window_start", y="alerts", color="alert_type", color_discrete_map=TYPE_COLORS,
                             labels={"window_start": "event time (5-min window, UTC)", "alerts": "alerts"},
                             hover_data={"rolling_1h": True, "distinct_wallets": True})
                st.markdown("**Alerts per 5-minute window, by type**")
                st.plotly_chart(style(fig, 320), width="stretch", key="win")
                source_note("MQL Q6 pipeline ($dateTrunc, $setWindowFields) over aml.alerts")
        with right:
            bt = df.groupby("alert_type").size().reindex(types).dropna().reset_index(name="alerts")
            fig = px.bar(bt, y="alert_type", x="alerts", orientation="h", color="alert_type",
                         color_discrete_map=TYPE_COLORS, text="alerts", labels={"alert_type": ""})
            fig.update_traces(textposition="outside", cliponaxis=False)
            fig.update_layout(showlegend=False)
            st.markdown("**By type**")
            st.plotly_chart(style(fig, 320), width="stretch", key="bytype")

        st.markdown("**Latest alerts**")
        cols = [c for c in ["written_at", "event_time", "alert_type", "source", "address", "counterparty",
                            "amount", "asset_symbol", "watchlist.risk_score", "watchlist.hop", "latency_s",
                            "tx_hash"] if c in df]
        st.dataframe(df[cols].head(200), hide_index=True, width="stretch",
                     column_config={"watchlist.risk_score": st.column_config.ProgressColumn(
                         "risk", min_value=0, max_value=1, format="%.3f"),
                         "amount": st.column_config.NumberColumn(format="%.4f")})
        st.caption(f"Updated {now:%H:%M:%S} UTC")

    feed()


# ================================================================ Incident replay
def page_replay() -> None:
    fa = D.csv("fanout_first_arrival.csv")
    ms = D.csv("fanout_milestones.csv")
    header("Case study: Bybit, 21 Feb 2025", "Bybit funds reached 79 wallets in 24 hours and 5,266 in 7 days",
           "The exploiter moved 503k ETH-eq to 42 FBI-listed wallets on day 0. Those wallets then released "
           "funds for 11 days. The watchlist has to refresh during an incident.")
    if fa.empty:
        st.warning("data/eda/fanout_first_arrival.csv not found.")
        return
    fa["hours"] = fa.hours_since_hack
    max_h = float(fa.hours.max())
    h = st.slider("Hours since the exploit (14:16 UTC, 21 Feb 2025)", 0.0, float(round(max_h + 1)), 72.0, 1.0)
    reached = fa[fa.hours <= h]
    m = st.columns(4)
    m[0].metric("Wallets reached", f"{len(reached):,}", f"of {len(fa):,}")
    m[1].metric("Hop 1", f"{(reached.hop == 1).sum():,}")
    m[2].metric("Hop 2", f"{(reached.hop == 2).sum():,}")
    m[3].metric("Share reached", f"{len(reached) / len(fa):.0%}")

    curve = fa.sort_values("hours").copy()
    curve["cum"] = curve.groupby("hop").cumcount() + 1
    fig = go.Figure()
    for hop in (1, 2):
        c = curve[curve.hop == hop]
        fig.add_scatter(x=c.hours / 24, y=c.cum, mode="lines", name=f"hop {hop}", line=dict(width=2, color=HOP_COLORS[hop]),
                        hovertemplate="day %{x:.1f}<br>%{y:,} wallets<extra>hop " + str(hop) + "</extra>")
    fig.add_vline(x=h / 24, line=dict(color=INK2, width=1, dash="dot"))
    fig.update_layout(xaxis_title="days since exploit", yaxis_title="wallets reached (cumulative)")
    c1, c2 = st.columns([2, 1])
    with c1:
        st.markdown("**Cumulative wallets reached, by hop**")
        st.plotly_chart(style(fig, 360), width="stretch")
        source_note("data/eda/fanout_first_arrival.csv (first time-respecting arrival per wallet)")
    with c2:
        st.markdown("**Milestones**")
        if not ms.empty:
            t = ms.assign(**{"within": ms.within_hours.map(lambda x: f"{x} h" if x < 48 else f"{x / 24:.0f} d")})
            st.dataframe(t[["within", "wallets_reached"]], hide_index=True, width="stretch")
    daily = D.hourly_fanout()
    daily["hop"] = daily.hop.astype(int)
    fig2 = px.bar(daily, x="day", y="transfers", color=daily.hop.map(lambda x: f"hop {x}"),
                  color_discrete_map={"hop 1": HOP_COLORS[1], "hop 2": HOP_COLORS[2]},
                  labels={"day": "", "transfers": "transfers per day", "color": ""})
    st.markdown("**Kept Bybit-lineage transfers per day**")
    st.plotly_chart(style(fig2, 300), width="stretch")
    source_note("data/parquet/subgraph_edges.parquet (bybit_lineage = true, 12,394 edges)")


# ================================================================ Graph
def render_network(edges: pd.DataFrame, focus: str, seeds: set[str]) -> str:
    from pyvis.network import Network

    net = Network(height="560px", width="100%", directed=True, bgcolor="#ffffff", font_color=INK, cdn_resources="in_line")
    net.barnes_hut(gravity=-6000, spring_length=140)
    nodes = set(edges.from_address) | set(edges.to_address)
    for n in nodes:
        if n == focus:
            color, size, group = "#257de0", 28, "selected wallet"
        elif n in seeds:
            color, size, group = "#6a4ce2", 20, "Bybit seed"
        elif n == D.THORCHAIN:
            color, size, group = "#f47230", 22, "THORChain router (explorer label)"
        else:
            color, size, group = "#9aa5b1", 12, "wallet"
        net.add_node(n, label=short(n), title=f"{n}\n{group}", color=color, size=size)
    mx = max(float(edges.eth_eq.max() or 1), 1.0)
    for r in edges.itertuples(index=False):
        net.add_edge(r.from_address, r.to_address, value=max(float(r.eth_eq), 0.01) / mx * 10,
                     title=f"{float(r.eth_eq):,.2f} ETH-eq, {int(r.n)} transfers", color="#b8c2cc")
    return net.generate_html(notebook=False)


def page_graph() -> None:
    header("Graph", "A few hop-1 conduits carry most of the laundered value",
           "Top 24 hop-1 wallets received 33% of the tainted ETH-eq and the top 500 received 65.5% (F17). "
           "Pick a wallet to see its paths from the Bybit seeds.")
    db = D.mongo_db()
    cons = D.csv("top_conduits.csv")
    if db is not None:
        prof = list(db.wallet_profiles.find(
            {"is_seed": False, "behaviour": {"$nin": ["contract", "sink"]}},
            {"features.risk_score": 1, "features.hop": 1, "features.eth_eq_in": 1, "features.eth_eq_out": 1,
             "features.n_receivers": 1, "features.dwell_min": 1, "behaviour": 1}).sort("features.risk_score", -1).limit(25))
        cons = pd.json_normalize(prof).rename(columns={"_id": "address", "features.risk_score": "risk_score",
                                                       "features.hop": "hop", "features.eth_eq_in": "eth_eq_in",
                                                       "features.eth_eq_out": "eth_eq_out",
                                                       "features.n_receivers": "receivers",
                                                       "features.dwell_min": "dwell_min"})
        src = "aml.wallet_profiles (top 25 conduits by risk score)"
    else:
        src = "data/eda/top_conduits.csv"
    left, right = st.columns([1, 1.5])
    with left:
        st.markdown("**Top conduits**")
        show = [c for c in ["address", "hop", "risk_score", "eth_eq_in", "eth_eq_out", "receivers", "dwell_min",
                            "behaviour", "out_degree"] if c in cons]
        st.dataframe(cons[show], hide_index=True, width="stretch", height=520,
                     column_config={"risk_score": st.column_config.ProgressColumn("risk", min_value=0, max_value=1, format="%.4f"),
                                    "eth_eq_in": st.column_config.NumberColumn("ETH-eq in", format="%.1f"),
                                    "eth_eq_out": st.column_config.NumberColumn("ETH-eq out", format="%.1f"),
                                    "dwell_min": st.column_config.NumberColumn("dwell (min)", format="%.0f")})
        source_note(src)
    with right:
        opts = list(cons.address)
        default = "0x36ed3c0213565530c35115d93a80f9c04d94e4cb"
        custom = st.text_input("Wallet address", value=opts[0] if opts else default).strip().lower()
        edges = D.neo4j_paths(custom)
        origin = "Neo4j (ftm-neo4j / Aura)"
        if edges is None or edges.empty:
            edges = D.parquet_paths(custom)
            origin = "Parquet subgraph (Neo4j not reachable or no Bybit path)"
        if edges.empty:
            st.info("No Bybit-lineage path found for this address.")
        else:
            seeds = set(D.seeds().query("is_bybit_seed").address)
            html = render_network(edges, custom, seeds)
            if hasattr(st, "iframe"):
                st.iframe(html, height=580)
            else:
                components.html(html, height=580, scrolling=False)
            st.markdown('<span class="src">Purple: Bybit seeds. Blue: selected wallet. Orange: THORChain router '
                        f'(public explorer label). Edge width: ETH-eq. Paths from {origin}.</span>',
                        unsafe_allow_html=True)
        if db is not None:
            p = db.wallet_profiles.find_one({"_id": custom})
            if p:
                f = p["features"]
                m = st.columns(4)
                m[0].metric("Risk score", f"{f['risk_score']:.3f}")
                m[1].metric("Hop", f["hop"])
                m[2].metric("ETH-eq in / out", f"{(f.get('eth_eq_in') or 0):,.0f} / {(f.get('eth_eq_out') or 0):,.0f}")
                m[3].metric("Behaviour", p["behaviour"].replace("_", " "))
                with st.expander("Profile document (aml.wallet_profiles)"):
                    st.json({k: v for k, v in p.items() if k != "updated_at"}, expanded=False)


# ================================================================ Ask the analyst
def page_ask() -> None:
    header("AI analyst", "Ask the analyst",
           "A local model answers from stored facts through read-only MongoDB MCP tools. Each answer lists "
           "the tool calls it made.")
    try:
        from src.ai.agent import ask
    except Exception as e:  # noqa: BLE001
        st.warning(f"The AI agent is not available in this deployment ({type(e).__name__}: {e}). "
                   "It needs src/ai (W6) and a reachable Ollama server.")
        return
    if "chat" not in st.session_state:
        st.session_state.chat = []
    ex = st.columns(3)
    examples = ["Why was 0x36ed3c0213565530c35115d93a80f9c04d94e4cb flagged?",
                "How many wallets have risk_score >= 0.9?",
                "Which hop-1 wallets sent funds to the THORChain router?"]
    picked = None
    for i, q in enumerate(examples):
        if ex[i].button(q, key=f"ex{i}", width="stretch"):
            picked = q
    for turn in st.session_state.chat:
        with st.chat_message(turn["role"]):
            st.markdown(turn["content"])
            if turn.get("tool_calls"):
                with st.expander(f"{len(turn['tool_calls'])} tool calls · {turn.get('model', '')}"):
                    for tc in turn["tool_calls"]:
                        st.json(tc, expanded=False)
    q = st.chat_input("Ask about a wallet, an alert or the Bybit case") or picked
    if q:
        st.session_state.chat.append({"role": "user", "content": q})
        with st.chat_message("user"):
            st.markdown(q)
        with st.chat_message("assistant"), st.spinner("Querying MongoDB through MCP…"):
            try:
                r = ask(q)
            except Exception as e:  # noqa: BLE001
                r = {"answer": f"AI step failed: {e}", "tool_calls": [], "model": "n/a"}
            st.markdown(r.get("answer", ""))
            tcs = r.get("tool_calls") or []
            with st.expander(f"{len(tcs)} tool calls · {r.get('model', '')}"):
                for tc in tcs:
                    st.json(tc, expanded=False)
        st.session_state.chat.append({"role": "assistant", "content": r.get("answer", ""),
                                      "tool_calls": tcs, "model": r.get("model", "")})


# ================================================================ Validation
def page_validation() -> None:
    header("Checks", "Validation",
           "Every query result is checked a second way. Five methods return the same 7,161 wallets.")
    files = D.results_files()
    rows = []
    for p in files:
        if p.suffix == ".json":
            j = D.read_json(p)
            if isinstance(j, dict) and isinstance(j.get("checks"), dict) and "pass" in j["checks"]:
                rows.append({"result": p.name, "query": j.get("query", ""), "pass": bool(j["checks"]["pass"]),
                             "ran_at": str(j.get("ran_at", ""))[:19]})
    if rows:
        st.markdown("**Query checks**")
        st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch",
                     column_config={"pass": st.column_config.CheckboxColumn("pass")})
    tab_ai, tab_res = st.tabs(["AI validation", "Query results"])
    with tab_ai:
        p = D.ROOT / "docs" / "ai_validation.md"
        if p.exists():
            st.markdown(p.read_text(encoding="utf-8"))
        else:
            st.info("docs/ai_validation.md is not written yet (W6).")
    with tab_res:
        if not files:
            st.info("queries/results is empty.")
            return
        pick = st.selectbox("Result file", [p.name for p in files])
        p = next(f for f in files if f.name == pick)
        if p.suffix == ".csv":
            st.dataframe(pd.read_csv(p), hide_index=True, width="stretch")
        elif p.suffix == ".json":
            st.json(D.read_json(p), expanded=1)
        else:
            st.code(p.read_text(encoding="utf-8", errors="replace")[:20000])


_PAGES = [(page_live, "Live feed", ":material/notifications_active:", "live"),
          (page_replay, "Incident replay", ":material/timeline:", "replay"),
          (page_graph, "Graph", ":material/hub:", "graph"),
          (page_ask, "Ask the analyst", ":material/forum:", "ask"),
          (page_validation, "Validation", ":material/fact_check:", "validation")]
_default = os.environ.get("FTM_DEFAULT_PAGE", "live")  # used by the headless smoke test
pages = [st.Page(f, title=t, icon=i, url_path=u, default=(u == _default)) for f, t, i, u in _PAGES]
with st.sidebar:
    st.markdown("### Follow the Money")
    st.caption("Graph-based AML monitoring of Ethereum transfers. Bybit hack case study, Feb 2025.")
nav = st.navigation(pages)
with st.sidebar:
    db_ok = D.mongo_db() is not None
    st.markdown(f"MongoDB: {'connected' if db_ok else 'not reachable'}")
nav.run()
