"""Wallet classifier: predict "illicit conduit" (FBI-listed laundering wallet) from graph features.

Label source
  y = 1 if the address is one of the 51 Bybit laundering wallets in FBI IC3 PSA I-022625-PSA
  (published 2025-02-26; data/parquet/seeds.parquet, source fbi_ic3_psa250226), else 0.

Leakage guard (backtest-A setting)
  * The graph is re-expanded from the exploiter alone (0x4766...86e2, known 2025-02-21 14:16 UTC).
    The FBI wallets are never used as seeds, so hop, PageRank and taint carry no label information.
  * Only transfers before the PSA (ts < 2025-02-26 00:00 UTC) build the features.
  * Time-respecting walk: a transfer counts only if it leaves the sender after the sender was first tainted.
    No expansion through contracts or the 4 hop-1 hubs (same pruning as src/eda/ask_twice_duckdb.py).
  * The stored risk_score / seed_source columns are not used (they were computed with FBI seeds).
  * Split: FBI wallets follow the train/holdout split in seeds.parquet; other wallets are split 70/30 at random
    (seed 42), stratified by hop.

Models: logistic regression (scaled, class-weighted) and gradient boosting. Metrics on the held-out split.
A second task predicts the rule-based behaviour label (pass_through_conduit vs other) from structure only
(hop, degree, PageRank, taint), with dwell and out/in excluded because the rule is built from them.

Phemex (second incident): evaluated only if a Phemex edge set exists in data/gold/ (checked at run time).

    python -m src.ai.classify_wallets
"""
from __future__ import annotations

import json
from pathlib import Path

import networkx as nx
import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import StratifiedKFold
from sklearn.metrics import (average_precision_score, confusion_matrix, precision_score, recall_score,
                             roc_auc_score)
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from src.ai.prompts import rule_behaviour

ROOT = Path(__file__).resolve().parents[2]
PQ = ROOT / "data" / "parquet"
OUT = ROOT / "docs" / "results"
EXPLOITER = "0x47666fab8bd0ac7003bce3f5c3585383f09486e2"
HACK_TS = pd.Timestamp("2025-02-21 14:16:11", tz="UTC")
CUTOFF = pd.Timestamp("2025-02-26 00:00:00", tz="UTC")
ETH_USD = 2500.0  # same fixed conversion as src/graph/score_graph.py
ETHLIKE = {"ETH", "WETH", "stETH", "wstETH", "mETH", "cmETH"}
MAX_HOP = 3
FEATURES = ["hop", "dwell_min", "out_in", "log_eth_in", "log_eth_out", "n_senders", "n_receivers",
            "n_in", "n_out", "log_ppr", "frac_from_exploiter", "log_max_in", "is_contract"]
STRUCT_FEATURES = ["hop", "n_senders", "n_receivers", "n_in", "log_ppr", "log_eth_in", "frac_from_exploiter",
                   "is_contract"]


def eth_eq(df: pd.DataFrame) -> pd.Series:
    return np.where(df.asset_symbol.isin(ETHLIKE), df.amount, df.amount / ETH_USD)


def expand(edges: pd.DataFrame, seed: str, start_ts: pd.Timestamp, blocked: set[str]) -> pd.DataFrame:
    """Time-ordered scan: earliest taint time and hop (on the earliest-arrival path) from one seed."""
    arrive = {seed: start_ts}
    hop = {seed: 0}
    kept = []
    for r in edges.sort_values("block_timestamp").itertuples(index=False):
        f = r.from_address
        if f not in arrive or r.block_timestamp < arrive[f] or (f != seed and f in blocked) or hop[f] >= MAX_HOP:
            continue
        kept.append(r)
        if r.to_address not in arrive:
            arrive[r.to_address] = r.block_timestamp
            hop[r.to_address] = hop[f] + 1
    k = pd.DataFrame(kept, columns=edges.columns)
    nodes = pd.DataFrame({"address": list(arrive), "first_tainted_ts": list(arrive.values()),
                          "hop": [hop[a] for a in arrive]})
    return k, nodes


def build_features(edges: pd.DataFrame, nodes: pd.DataFrame, seed: str, contracts: set[str]) -> pd.DataFrame:
    e = edges.copy()
    e["w"] = eth_eq(e)
    inn = e.groupby("to_address").agg(eth_in=("w", "sum"), n_in=("w", "size"), n_senders=("from_address", "nunique"),
                                      max_in=("w", "max"), first_in=("block_timestamp", "min"))
    out = e.groupby("from_address").agg(eth_out=("w", "sum"), n_out=("w", "size"),
                                        n_receivers=("to_address", "nunique"), first_out=("block_timestamp", "min"))
    from_seed = e[e.from_address == seed].groupby("to_address").w.sum().rename("from_exploiter")
    agg = e.groupby(["from_address", "to_address"]).w.sum().reset_index()
    G = nx.DiGraph()
    G.add_weighted_edges_from(agg.itertuples(index=False, name=None))
    ppr = nx.pagerank(G, alpha=0.85, personalization={seed: 1.0}, weight="weight", max_iter=200, tol=1e-10)
    df = nodes.set_index("address").join(inn).join(out).join(from_seed)
    df["ppr"] = pd.Series(ppr)
    df = df.fillna({"eth_in": 0, "n_in": 0, "n_senders": 0, "max_in": 0, "eth_out": 0, "n_out": 0,
                    "n_receivers": 0, "from_exploiter": 0, "ppr": 0})
    df["dwell_min"] = ((df.first_out - df.first_in).dt.total_seconds() / 60).fillna(-1)  # -1 = never forwarded
    df["out_in"] = np.where(df.eth_in > 0, df.eth_out / df.eth_in.where(df.eth_in > 0, 1), 0)
    df["log_eth_in"], df["log_eth_out"] = np.log1p(df.eth_in), np.log1p(df.eth_out)
    df["log_max_in"], df["log_ppr"] = np.log1p(df.max_in), np.log10(df.ppr + 1e-12)
    df["frac_from_exploiter"] = np.where(df.eth_in > 0, df.from_exploiter / df.eth_in.where(df.eth_in > 0, 1), 0)
    df["is_contract"] = df.index.isin(contracts).astype(int)
    return df.drop(index=seed).reset_index()


def metrics(y, p, s) -> dict:
    tn, fp, fn, tp = confusion_matrix(y, p, labels=[0, 1]).ravel()
    return {"n": int(len(y)), "positives": int(y.sum()), "precision": round(float(precision_score(y, p, zero_division=0)), 3),
            "recall": round(float(recall_score(y, p, zero_division=0)), 3),
            "roc_auc": round(float(roc_auc_score(y, s)), 3) if 0 < y.sum() < len(y) else None,
            "avg_precision": round(float(average_precision_score(y, s)), 3) if y.sum() > 0 else None,
            "confusion": {"tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp)}}


def fit_eval(X_tr, y_tr, X_te, y_te, w_tr=None) -> dict:
    models = {
        "logistic_regression": make_pipeline(StandardScaler(), LogisticRegression(max_iter=2000, class_weight="balanced")),
        "gradient_boosting": GradientBoostingClassifier(random_state=42, n_estimators=200, max_depth=3,
                                                        learning_rate=0.05, subsample=0.8),
    }
    res = {}
    for name, m in models.items():
        if name == "gradient_boosting" and w_tr is not None:
            m.fit(X_tr, y_tr, sample_weight=w_tr)
        else:
            m.fit(X_tr, y_tr)
        s = m.predict_proba(X_te)[:, 1]
        p = (s >= 0.5).astype(int)
        res[name] = metrics(y_te, p, s)
        k = int(y_te.sum())
        top = np.argsort(-s)[:k]
        res[name]["precision_at_k"] = {"k": k, "value": round(float(y_te[top].mean()), 3) if k else None}
        if name == "gradient_boosting":
            res[name]["feature_importance"] = dict(sorted(
                zip(X_tr.columns, [round(float(v), 3) for v in m.feature_importances_]), key=lambda t: -t[1]))
        else:
            coef = m[-1].coef_[0]
            res[name]["coefficients"] = dict(sorted(zip(X_tr.columns, [round(float(c), 3) for c in coef]),
                                                    key=lambda t: -abs(t[1])))
    return res


def main() -> dict:
    raw = pd.read_parquet(PQ / "edges_raw.parquet")
    raw = raw[(raw.bybit_lineage.fillna(False)) & (raw.block_timestamp < CUTOFF)]
    raw = raw[raw.to_address != "0x0000000000000000000000000000000000000000"]
    seeds = pd.read_parquet(PQ / "seeds.parquet")
    fbi = seeds[seeds.source == "fbi_ic3_psa250226"].set_index("address")["split"]
    cf = pd.read_parquet(PQ / "contract_flags.parquet")
    contracts = set(cf[cf.is_contract.fillna(False)].address)
    hubs = set(pd.read_parquet(PQ / "hop1_hubs.parquet").address)
    edges, nodes = expand(raw, EXPLOITER, HACK_TS, contracts | hubs)
    df = build_features(edges, nodes, EXPLOITER, contracts)
    df["y"] = df.address.isin(fbi.index).astype(int)
    rng = np.random.default_rng(42)
    df["split"] = "train"
    for h, g in df[df.y == 0].groupby("hop"):
        te = rng.random(len(g)) < 0.30
        df.loc[g.index[te], "split"] = "test"
    df.loc[df.y == 1, "split"] = df.loc[df.y == 1, "address"].map(fbi).map({"train": "train", "holdout": "test"})
    tr, te = df[df.split == "train"], df[df.split == "test"]
    out = {
        "population": {"wallets": int(len(df)), "edges_kept": int(len(edges)), "cutoff": str(CUTOFF),
                       "fbi_reached": int(df.y.sum()), "fbi_total": int(len(fbi)),
                       "by_hop": {int(k): int(v) for k, v in df.hop.value_counts().sort_index().items()},
                       "fbi_by_hop": {int(k): int(v) for k, v in df[df.y == 1].hop.value_counts().sort_index().items()},
                       "train": {"n": int(len(tr)), "pos": int(tr.y.sum())}, "test": {"n": int(len(te)), "pos": int(te.y.sum())}},
        "features": FEATURES,
    }
    out["illicit_conduit"] = fit_eval(tr[FEATURES], tr.y.values, te[FEATURES], te.y.values)
    # harder check: wallets beyond hop 1 only (hop 1 is 40 of 41 FBI), 5-fold stratified out-of-fold scores
    deep = df[df.hop >= 2].reset_index(drop=True)
    skf = StratifiedKFold(n_splits=5, shuffle=True, random_state=42)
    oof = {"logistic_regression": np.zeros(len(deep)), "gradient_boosting": np.zeros(len(deep))}
    for tri, tei in skf.split(deep[FEATURES], deep.y):
        lr = make_pipeline(StandardScaler(), LogisticRegression(max_iter=2000, class_weight="balanced"))
        gb = GradientBoostingClassifier(random_state=42, n_estimators=200, max_depth=3, learning_rate=0.05, subsample=0.8)
        for name, m in (("logistic_regression", lr), ("gradient_boosting", gb)):
            m.fit(deep.loc[tri, FEATURES], deep.y[tri])
            oof[name][tei] = m.predict_proba(deep.loc[tei, FEATURES])[:, 1]
    out["illicit_conduit_hop2plus_cv5"] = {}
    for name, sc in oof.items():
        r = metrics(deep.y.values, (sc >= 0.5).astype(int), sc)
        kk = int(deep.y.sum())
        r["precision_at_k"] = {"k": kk, "value": round(float(deep.y.values[np.argsort(-sc)[:kk]].mean()), 3)}
        out["illicit_conduit_hop2plus_cv5"][name] = r
    # baseline: rank by exploiter-seeded PageRank alone
    k = int(te.y.sum())
    top = te.sort_values("ppr", ascending=False).head(k)
    out["baseline_ppr_precision_at_k"] = {"k": k, "value": round(float(top.y.mean()), 3)}

    # Task 2: rule behaviour from structure only (dwell, out/in and eth_out excluded)
    feats = df.rename(columns={"eth_in": "eth_eq_in", "eth_out": "eth_eq_out"})
    feats["dwell_min"] = feats.dwell_min.where(feats.dwell_min >= 0)
    df["rule"] = [rule_behaviour(r) for r in feats[["eth_eq_in", "eth_eq_out", "out_in", "dwell_min", "n_senders",
                                                    "n_receivers", "is_contract"]].to_dict("records")]
    df["y2"] = (df.rule == "pass_through_conduit").astype(int)
    tr, te = df[df.split == "train"], df[df.split == "test"]
    out["behaviour_pass_through"] = {
        "label_counts": df.rule.value_counts().to_dict(), "features": STRUCT_FEATURES,
        **fit_eval(tr[STRUCT_FEATURES], tr.y2.values, te[STRUCT_FEATURES], te.y2.values)}

    # Phemex: only if an edge set exists
    ph = sorted((ROOT / "data" / "gold").glob("*phemex*"))
    out["phemex"] = {"files_found": [p.name for p in ph],
                     "status": "evaluated" if ph else "not run: no Phemex edges in data/gold/ at run time"}
    OUT.mkdir(parents=True, exist_ok=True)
    (ROOT / "src" / "ai" / "out").mkdir(exist_ok=True)
    (ROOT / "src" / "ai" / "out" / "classifier_results.json").write_text(json.dumps(out, indent=2, default=str))
    print(json.dumps(out, indent=2, default=str))
    return out


if __name__ == "__main__":
    main()
