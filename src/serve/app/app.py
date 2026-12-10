"""Follow the Money: AML monitoring dashboard (Streamlit).

    streamlit run src/serve/app/app.py          (from the project root)

Pages: Live feed, Incident replay, Graph, Ask the analyst.
Reads MongoDB (MONGODB_URI_READER, falls back to the local ftm-atlas container), Neo4j (NEO4J_* if
reachable, else the Parquet subgraph) and the EDA / query-result files in the repo.
"""
from __future__ import annotations

import datetime as dt
import os
import sys
from pathlib import Path

import numpy as np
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
LIVE_CSS = """<style>
  .live-bar {display:flex; align-items:center; gap:1.1rem; padding:0.55rem 0.9rem; border:1px solid #e6e6e6;
             border-radius:6px; background:#fff; font-size:0.98rem; color:#191919; margin-bottom:0.6rem;}
  .live-dot {width:11px; height:11px; border-radius:50%; background:#d93025; display:inline-block;
             animation:pulse 1.4s infinite;}
  .live-tag {font-weight:700; color:#d93025; letter-spacing:0.08em;}
  .live-off .live-dot {background:#999; animation:none;} .live-off .live-tag {color:#999;}
  .live-mono {font-family:ui-monospace,Consolas,monospace;}
  .live-mute {color:#666;}
  @keyframes pulse {0% {box-shadow:0 0 0 0 rgba(217,48,37,.6);} 70% {box-shadow:0 0 0 9px rgba(217,48,37,0);}
                    100% {box-shadow:0 0 0 0 rgba(217,48,37,0);}}
</style>"""


def page_live() -> None:
    header("Monitor", "Live alert feed: Ethereum mainnet")
    db = D.mongo_db()
    if db is None:
        st.warning("MongoDB is not reachable. Set MONGODB_URI_READER or start the ftm-atlas container.")
        return
    st.markdown(LIVE_CSS, unsafe_allow_html=True)

    # Heartbeat: redraws every second so the audience sees blocks arrive (one every ~12 s).
    @st.fragment(run_every=1.0)
    def heartbeat() -> None:
        now = dt.datetime.now(dt.timezone.utc)
        s = D.listener_status()
        b = (s or {}).get("block")
        age = now.timestamp() - s["log_mtime"] if s else 1e9
        on = b is not None and age < 60
        txt = (f'block <b class="live-mono">#{b["number"]:,}</b> · {b["txs"]:,} txs · '
               f'{b["eth"] + b["token"]:,} transfers sent to Kafka · node lag {b["lag_s"]:.1f} s') if b else "no blocks yet"
        ago = f"last block {age:.0f} s ago" if s else ""
        st.markdown(f'<div class="live-bar {"" if on else "live-off"}"><span class="live-dot"></span>'
                    f'<span class="live-tag">{"LIVE" if on else "OFFLINE"}</span>'
                    f'<span class="live-mono">{now:%H:%M:%S} UTC</span><span>{txt}</span>'
                    f'<span class="live-mute">{ago}</span></div>', unsafe_allow_html=True)

    heartbeat()

    c1, c2, c4 = st.columns([1.2, 2.2, 1])
    windows = {"Last 10 minutes": 10, "Last hour": 60, "Last 24 hours": 1440}
    win_sel = c1.selectbox("Window", list(windows), index=0)
    types = ["LIST_HIT", "GRAPH_HIT", "PASS_THROUGH"]
    type_sel = c2.multiselect("Alert type", types, default=types)
    refresh = c4.selectbox("Refresh", ["2s", "5s", "10s", "off"], index=0)
    base: dict = {"alert_type": {"$in": type_sel or types}, "source": "live", "loaded_by": {"$exists": False}}

    @st.fragment(run_every=None if refresh == "off" else refresh)
    def feed() -> None:
        now = dt.datetime.now(dt.timezone.utc)
        mins = windows[win_sel]
        since = now - dt.timedelta(minutes=mins)
        df = D.alerts_df(db, dict(base, written_at={"$gte": since}))
        sb = D.spark_batches(db, since)
        i2w = df.ingest_to_write_s.dropna() if "ingest_to_write_s" in df else pd.Series(dtype=float)
        m = st.columns(5)
        m[0].metric("Transfers scored", f"{int(sb.n_edges.sum()):,}", help="aml.stream_metrics, live micro-batches")
        m[1].metric("Micro-batches", f"{len(sb):,}")
        m[2].metric("Alerts", f"{len(df):,}")
        m[3].metric("Wallets alerted", f"{(df.address.nunique() if len(df) else 0):,}")
        m[4].metric("Kafka to alert p50/p95", f"{i2w.quantile(.5):.1f} / {i2w.quantile(.95):.1f} s" if len(i2w) else "n/a",
                    help="written_at minus Kafka ingest time")

        # One figure, two panels on a shared time axis: transfers scored (top), alerts by type (bottom).
        from plotly.subplots import make_subplots

        freq = "1min" if mins <= 60 else "15min"
        label = "minute" if freq == "1min" else "15 minutes"
        idx = pd.date_range(pd.Timestamp(since).floor(freq), pd.Timestamp(now).floor(freq), freq=freq)
        tr = (sb.set_index("written_at").n_edges.resample(freq).sum() if len(sb) else pd.Series(dtype=float))
        tr = tr.reindex(idx, fill_value=0)
        fig = make_subplots(rows=2, cols=1, shared_xaxes=True, vertical_spacing=0.08, row_heights=[0.45, 0.55],
                            subplot_titles=(f"Transfers scored per {label}", f"Alerts per {label}, by type"))
        fig.add_scatter(x=idx, y=tr.values, name="transfers scored", mode="lines+markers", showlegend=False,
                        line=dict(color="#5b6b80", width=2.5), marker=dict(size=6),
                        fill="tozeroy", fillcolor="rgba(91,107,128,0.08)",
                        hovertemplate="%{x|%H:%M}<br>%{y:,} transfers<extra></extra>", row=1, col=1)
        for t in types:
            a = df[df.alert_type == t] if len(df) else df
            n = (a.set_index("written_at").resample(freq).size() if len(a) else pd.Series(dtype=float)).reindex(idx, fill_value=0)
            fig.add_bar(x=idx, y=n.values, name=t, marker_color=TYPE_COLORS[t],
                        hovertemplate="%{x|%H:%M}<br>%{y} alerts<extra>" + t + "</extra>", row=2, col=1)
        fig.update_layout(barmode="stack")
        fig.update_xaxes(range=[since, now + dt.timedelta(seconds=30)])
        fig.update_yaxes(rangemode="tozero")
        fig.update_yaxes(tickformat="d", row=2, col=1)
        fig.update_annotations(font=dict(size=13, color=INK2), x=0, xanchor="left")
        style(fig, 420).update_layout(legend=dict(orientation="h", y=-0.14, x=0), margin=dict(t=30, b=40))
        st.plotly_chart(fig, width="stretch", key="livechart")
        source_note("aml.stream_metrics (Spark micro-batches) and aml.alerts, both written by the Spark Structured Streaming job")

        st.markdown("**Latest alerts**")
        if df.empty:
            st.info(f"No alerts in the {win_sel.lower()}. Alerts fire when a watchlist wallet moves money.")
        else:
            cols = [c for c in ["written_at", "alert_type", "address", "counterparty", "amount", "asset_symbol",
                                "watchlist.risk_score", "watchlist.hop", "ingest_to_write_s", "tx_hash"] if c in df]
            st.dataframe(df[cols].head(200), hide_index=True, width="stretch",
                         column_config={"watchlist.risk_score": st.column_config.ProgressColumn(
                             "risk", min_value=0, max_value=1, format="%.3f"),
                             "amount": st.column_config.NumberColumn(format="%.4f"),
                             "ingest_to_write_s": st.column_config.NumberColumn("Kafka to alert (s)", format="%.1f")})

    feed()


REPLAY_T0 = dt.datetime(2025, 2, 21, 14, 16, tzinfo=dt.timezone.utc)


@st.cache_data(ttl=900, show_spinner="Loading the Bybit replay alerts…")
def replay_alerts() -> pd.DataFrame:
    """Alerts the Spark stream wrote while replaying the Bybit week (event time in Feb 2025)."""
    db = D.mongo_db()
    if db is None:
        return pd.DataFrame()
    df = D.alerts_df(db, {"source": "replay", "event_time": {"$lt": dt.datetime(2025, 4, 1, tzinfo=dt.timezone.utc)}},
                     limit=60000)
    if not df.empty:
        df["h"] = (df.event_time - pd.Timestamp(REPLAY_T0)).dt.total_seconds() / 3600
        df = df.sort_values("h").reset_index(drop=True)
    return df


def page_replay() -> None:
    header("Case study: Bybit, 21 Feb 2025", "Incident replay: what the pipeline would have caught")
    al = replay_alerts()
    fa = D.csv("fanout_first_arrival.csv")
    if al.empty or fa.empty:
        st.warning("Replay alerts (aml.alerts, source = replay) or data/eda/fanout_first_arrival.csv not found.")
        return
    first_alert = al.groupby("address").h.min()
    fa = fa.assign(h=fa.hours_since_hack, caught_h=fa.address.map(first_alert))
    end_h = float(np.ceil(al.h.max() + 2))
    total_reached = int((fa.h <= end_h).sum())
    total_caught = int((fa.caught_h <= end_h).sum())
    st.markdown(f'<div class="takeaway">The same Spark job replayed the 7 days after the theft against the graph watchlist. '
                f'It alerted on {total_caught:,} of the {total_reached:,} wallets the funds reached. The watchlist here is the '
                f'full incident graph; slide 10 shows the day-0 list.</div>',
                unsafe_allow_html=True)

    ctl = st.columns([1, 1.4, 3])
    play = ctl[0].toggle("Play", value=True, key="replay_play")
    speed = ctl[1].selectbox("Speed", [2, 4, 8], index=1, key="replay_speed",
                             format_func=lambda x: f"{x} hours per second")
    if "replay_h" not in st.session_state:
        st.session_state.replay_h = 0.0
    al["win_h"] = (al.h // 6) * 6
    per_win = al.groupby(["win_h", "alert_type"]).size().reset_index(name="alerts")
    types = ["LIST_HIT", "GRAPH_HIT", "PASS_THROUGH"]

    # Plays the incident forward on its own: the clock advances `speed` hours each second and loops.
    @st.fragment(run_every=1.0 if play else None)
    def clock() -> None:
        if play:
            h = st.session_state.replay_h + speed
            st.session_state.replay_h = h = 0.0 if h > end_h else h
        else:
            h = st.slider("Hours since the exploit (14:16 UTC, 21 Feb 2025)", 0.0, end_h,
                          float(st.session_state.replay_h), 1.0)
            st.session_state.replay_h = h
        st.markdown(f"### {REPLAY_T0 + dt.timedelta(hours=h):%a %d %b, %H:%M} UTC  ·  day {h / 24:.1f} since the theft")
        now = al[al.h <= h]
        reached = int((fa.h <= h).sum())
        caught = int((fa.caught_h <= h).sum())
        m = st.columns(5)
        m[0].metric("Alerts", f"{len(now):,}")
        m[1].metric("Wallets alerted", f"{now.address.nunique():,}")
        m[2].metric("Wallets reached by funds", f"{reached:,}")
        m[3].metric("Reached wallets caught", f"{caught:,}")
        m[4].metric("Catch rate", f"{caught / reached:.0%}" if reached else "n/a")

        w = per_win[per_win.win_h + 6 <= h + 6]
        w = w[w.win_h <= h]
        fig = px.bar(w, x=w.win_h / 24, y="alerts", color="alert_type", color_discrete_map=TYPE_COLORS,
                     category_orders={"alert_type": types},
                     labels={"x": "days since exploit (6-hour windows)", "alerts": "alerts", "alert_type": ""})
        fig.update_traces(width=0.24)
        fig.update_layout(xaxis_range=[0, end_h / 24], yaxis_range=[0, per_win.groupby("win_h").alerts.sum().max() * 1.1])
        st.markdown("**Alerts per 6-hour window, by type**")
        st.plotly_chart(style(fig, 340), width="stretch", key="rwin")
        st.markdown("**Latest alerts**")
        cols = [c for c in ["event_time", "alert_type", "address", "counterparty", "amount", "asset_symbol",
                            "watchlist.risk_score", "watchlist.hop", "tx_hash"] if c in now]
        st.dataframe(now[cols].iloc[::-1].head(12), hide_index=True, width="stretch",
                     column_config={"watchlist.risk_score": st.column_config.ProgressColumn(
                         "risk", min_value=0, max_value=1, format="%.3f"),
                         "amount": st.column_config.NumberColumn(format="%.4f")})

    clock()
    source_note("aml.alerts (source = replay): Bybit-week transfers pushed through Redpanda and the Spark scoring job. "
                "Reached: data/eda/fanout_first_arrival.csv. Scored against the final graph watchlist; "
                "slide 10 shows the day-0 list.")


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
        st.markdown("**Top conduits** · click a row to see its paths")
        show = [c for c in ["address", "hop", "risk_score", "eth_eq_in", "eth_eq_out", "receivers", "dwell_min",
                            "behaviour", "out_degree"] if c in cons]
        sel = st.dataframe(cons[show], hide_index=True, width="stretch", height=520, key="conduits",
                     on_select="rerun", selection_mode="single-row",
                     column_config={"risk_score": st.column_config.ProgressColumn("risk", min_value=0, max_value=1, format="%.4f"),
                                    "eth_eq_in": st.column_config.NumberColumn("ETH-eq in", format="%.1f"),
                                    "eth_eq_out": st.column_config.NumberColumn("ETH-eq out", format="%.1f"),
                                    "dwell_min": st.column_config.NumberColumn("dwell (min)", format="%.0f")})
        source_note(src)
    with right:
        opts = list(cons.address)
        default = "0x36ed3c0213565530c35115d93a80f9c04d94e4cb"
        rows = sel.selection.rows if sel is not None else []
        picked = opts[rows[0]] if rows else (opts[0] if opts else default)
        typed = st.text_input("Wallet address (or paste any address)", value="", placeholder=picked).strip().lower()
        custom = typed or picked
        st.markdown(f"Showing paths from the Bybit seeds to `{custom}`")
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
ASK_EXAMPLES = ["Why was 0x36ed3c0213565530c35115d93a80f9c04d94e4cb flagged?",
                "How many wallets have risk_score >= 0.9?",
                "Which hop-1 wallets sent funds to the THORChain router?"]
RECORDED = D.ROOT / "src" / "ai" / "out" / "demo_answers.json"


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
    recorded = D.read_json(RECORDED) if RECORDED.exists() else {}
    recorded = recorded if isinstance(recorded, dict) else {}
    use_rec = st.toggle("Examples: show the recorded run (the model runs on CPU, about 40 s per answer)",
                        value=bool(recorded), disabled=not recorded,
                        help=f"Saved from real runs of the same agent: {RECORDED.relative_to(D.ROOT)}. "
                             "Typed questions always run live.")
    ex = st.columns(3)
    picked = None
    for i, q in enumerate(ASK_EXAMPLES):
        if ex[i].button(q, key=f"ex{i}", width="stretch"):
            picked = q

    def show(turn: dict) -> None:
        st.markdown(turn["content"])
        tcs = turn.get("tool_calls") or []
        meta = " · ".join(x for x in [f"{len(tcs)} tool calls", turn.get("model", ""),
                                      f"{turn['seconds']:.0f} s" if turn.get("seconds") else "",
                                      turn.get("tag", "")] if x)
        with st.expander(meta):
            for tc in tcs:
                st.json(tc, expanded=False)

    for turn in st.session_state.chat:
        with st.chat_message(turn["role"]):
            show(turn) if turn["role"] == "assistant" else st.markdown(turn["content"])
    typed = st.chat_input("Ask about a wallet, an alert or the Bybit case")
    q = typed or picked
    if not q:
        return
    st.session_state.chat.append({"role": "user", "content": q})
    with st.chat_message("user"):
        st.markdown(q)
    with st.chat_message("assistant"):
        rec = recorded.get(q) if (use_rec and not typed) else None
        if rec:
            r = dict(rec, tag=f"recorded run, {str(rec.get('ran_at', ''))[:16]} UTC")
        else:
            t0 = dt.datetime.now()
            with st.status("Model is choosing a MongoDB tool…", expanded=True) as status:
                def on_event(kind: str, payload: dict) -> None:
                    secs = (dt.datetime.now() - t0).total_seconds()
                    if kind == "tool_call":
                        status.update(label=f"Calling {payload.get('name')} ({secs:.0f} s)")
                        st.write(f"{secs:.0f} s · tool call `{payload.get('name')}` "
                                 f"`{str(payload.get('arguments'))[:160]}`")
                    elif kind == "tool_result":
                        status.update(label=f"Writing the answer from the tool result ({secs:.0f} s)")
                        st.write(f"{secs:.0f} s · result received")
                try:
                    r = ask(q, on_event=on_event)
                except Exception as e:  # noqa: BLE001
                    r = {"answer": f"AI step failed: {e}", "tool_calls": [], "model": "n/a"}
                status.update(label=f"Answered in {(dt.datetime.now() - t0).total_seconds():.0f} s",
                              state="complete", expanded=False)
            r["tag"] = "live run"
        turn = {"role": "assistant", "content": r.get("answer", ""), "tool_calls": r.get("tool_calls") or [],
                "model": r.get("model", ""), "seconds": r.get("seconds"), "tag": r.get("tag", "")}
        show(turn)
    st.session_state.chat.append(turn)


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
          (page_ask, "Ask the analyst", ":material/forum:", "ask")]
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
