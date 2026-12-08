"""Validate the AI step. Writes docs/ai_validation.md and src/ai/out/validation.json.

(a) Fact check of every model explanation in aml.explanations against graph facts:
    hops = features.hop (min hop from the Bybit seeds), every consecutive path pair is an edge in
    data/parquet/subgraph_edges.parquet and a SENT edge in Neo4j (if reachable at NEO4J_*),
    path runs seed -> flagged wallet with `hops` edges, amount_eth_eq within 1% of features.eth_eq_in,
    seed_address is a Bybit seed in data/parquet/seeds.parquet, first_tainted_ts within 60 s of
    features.first_in_ts, incident_id names Bybit.
(b) Behaviour: model label against the rule-based label (src/ai/prompts.rule_behaviour), agreement and Cohen's kappa.
(c) Hand-label sheet docs/hand_labels_template.csv (30 alerts, blind: facts only, no model or rule label).
    If docs/hand_labels.csv exists (the filled copy), it is scored against the model and the rule.
(d) Ask-it-twice through MCP: the 7,161 question, asked twice with the plain chat prompt and twice with the
    ask-it-twice skill added; logs the MQL the model wrote and whether its answer contains 7,161.

    python -m src.ai.validate              # all parts
    python -m src.ai.validate --skip-ask   # (a)-(c) only
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
from collections import Counter
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import cohen_kappa_score

from src.ai.explain_alerts import writer_db
from src.ai.mcp_bridge import load_env, ollama_model
from src.ai.prompts import BEHAVIOURS, rule_behaviour

ROOT = Path(__file__).resolve().parents[2]
PQ = ROOT / "data" / "parquet"
OUT = ROOT / "src" / "ai" / "out"
DOC = ROOT / "docs" / "ai_validation.md"
HAND_TEMPLATE = ROOT / "docs" / "hand_labels_template.csv"
HAND_FILLED = ROOT / "docs" / "hand_labels.csv"
TARGET = 7161
QUESTION = "How many distinct non-seed wallets are within 2 hops of the Bybit seeds?"
FIELDS = ["hops", "path_edges_parquet", "path_edges_neo4j", "path_shape", "amount_eth_eq", "seed_in_labels",
          "first_tainted_ts", "incident_id", "parse"]


def neo4j_edges(pairs: set[tuple[str, str]]) -> tuple[set | None, str]:
    load_env()
    try:
        from neo4j import GraphDatabase

        d = GraphDatabase.driver(os.environ["NEO4J_URI"], auth=(os.environ.get("NEO4J_USER", "neo4j"),
                                                                 os.environ["NEO4J_PASSWORD"]))
        with d.session() as s:
            rows = s.run("UNWIND $p AS p MATCH (a:Wallet {address: p[0]})-[:SENT]->(b:Wallet {address: p[1]}) "
                         "RETURN DISTINCT a.address AS f, b.address AS t", p=[list(x) for x in pairs]).data()
        d.close()
        return {(r["f"], r["t"]) for r in rows}, f"reachable at {os.environ['NEO4J_URI']}"
    except Exception as e:  # noqa: BLE001
        return None, f"not reachable ({type(e).__name__})"


def _ts(x):
    if x is None or x == "":
        return None
    if isinstance(x, dt.datetime):
        return x if x.tzinfo else x.replace(tzinfo=dt.timezone.utc)
    try:
        t = pd.Timestamp(str(x))
        return (t if t.tzinfo else t.tz_localize("UTC")).to_pydatetime()
    except Exception:  # noqa: BLE001
        return None


def fact_check(db, model: str) -> tuple[pd.DataFrame, dict]:
    ex = list(db.explanations.find({"placeholder": False, "model": model}))
    prof = {d["_id"]: d for d in db.wallet_profiles.find({"_id": {"$in": [e["address"] for e in ex]}},
                                                          {"features": 1, "top_destinations": 1})}
    se = pd.read_parquet(PQ / "subgraph_edges.parquet", columns=["from_address", "to_address"])
    pq_pairs = set(zip(se.from_address, se.to_address))
    seeds = pd.read_parquet(PQ / "seeds.parquet")
    bybit_seeds = set(seeds[seeds.is_bybit_seed.fillna(False)].address)
    all_pairs = set()
    for e in ex:
        p = [str(a).lower() for a in (e.get("path") or [])]
        all_pairs |= set(zip(p[:-1], p[1:]))
    neo, neo_status = neo4j_edges(all_pairs)
    rows = []
    for e in ex:
        f = prof.get(e["address"], {}).get("features", {})
        path = [str(a).lower() for a in (e.get("path") or [])]
        pairs = list(zip(path[:-1], path[1:]))
        amt, true_amt = e.get("amount_eth_eq"), f.get("eth_eq_in")
        t_model, t_true = _ts(e.get("first_tainted_ts")), _ts(f.get("first_in_ts"))
        r = {"alert_id": e["_id"], "address": e["address"], "true_hop": f.get("hop"), "model_hops": e.get("hop"),
             "true_eth_eq_in": true_amt, "model_amount": amt, "path_len": len(path),
             "model_behaviour": e.get("behaviour"), "rule_behaviour": rule_behaviour(f) if f else None,
             "n_tool_calls": e.get("n_tool_calls"), "seconds": e.get("seconds")}
        r["parse"] = bool(e.get("parse_ok"))
        r["hops"] = e.get("hop") is not None and e.get("hop") == f.get("hop")
        r["path_edges_parquet"] = len(pairs) > 0 and all(p in pq_pairs for p in pairs)
        r["path_edges_neo4j"] = None if neo is None else (len(pairs) > 0 and all(p in neo for p in pairs))
        r["path_shape"] = (len(path) >= 2 and path[-1] == e["address"] and
                           path[0] == str(e.get("seed_address") or "").lower() and len(pairs) == e.get("hop"))
        r["amount_eth_eq"] = (isinstance(amt, (int, float)) and true_amt not in (None, 0)
                              and abs(amt - true_amt) <= 0.01 * abs(true_amt))
        r["seed_in_labels"] = str(e.get("seed_address") or "").lower() in bybit_seeds
        r["first_tainted_ts"] = (t_model is not None and t_true is not None
                                 and abs((t_model - t_true).total_seconds()) <= 60)
        r["incident_id"] = "bybit" in str(e.get("incident_id") or "").lower()
        checks = [r[k] for k in FIELDS if r[k] is not None]
        r["n_errors"] = int(sum(not c for c in checks))
        rows.append(r)
        db.explanations.update_one({"_id": e["_id"]}, {"$set": {"validation": {
            **{k: r[k] for k in FIELDS}, "n_errors": r["n_errors"], "rule_behaviour": r["rule_behaviour"],
            "checked_at": dt.datetime.now(dt.timezone.utc), "checker": "src/ai/validate.py"}}})
    df = pd.DataFrame(rows)
    return df, {"neo4j": neo_status, "n": len(df)}


def behaviour_agreement(df: pd.DataFrame) -> dict:
    d = df.dropna(subset=["model_behaviour", "rule_behaviour"])
    if d.empty:
        return {"n": 0}
    labels = [b for b in BEHAVIOURS if b in set(d.model_behaviour) | set(d.rule_behaviour)]
    ct = pd.crosstab(d.rule_behaviour, d.model_behaviour).reindex(index=labels, columns=labels, fill_value=0)
    return {"n": int(len(d)), "agreement": round(float((d.model_behaviour == d.rule_behaviour).mean()), 3),
            "kappa": round(float(cohen_kappa_score(d.rule_behaviour, d.model_behaviour)), 3),
            "rule_counts": d.rule_behaviour.value_counts().to_dict(),
            "model_counts": d.model_behaviour.value_counts().to_dict(), "crosstab": ct}


def hand_sheet(db, df: pd.DataFrame, n: int = 30) -> dict:
    if df.empty:
        return {"written": False}
    pick = df.sample(n=min(n, len(df)), random_state=7).address.tolist()
    prof = {d["_id"]: d for d in db.wallet_profiles.find({"_id": {"$in": pick}})}
    rows = []
    for i, a in enumerate(pick, 1):
        f = prof[a]["features"]
        tops = "; ".join(f"{t['address']} ({t['eth_eq']:.2f} ETH-eq)" for t in (prof[a].get("top_destinations") or []))
        rows.append({"row": i, "address": a, "etherscan": f"https://etherscan.io/address/{a}", "hop": f.get("hop"),
                     "is_contract": f.get("is_contract"), "eth_eq_in": f.get("eth_eq_in"),
                     "eth_eq_out": f.get("eth_eq_out"), "out_in": f.get("out_in"), "dwell_min": f.get("dwell_min"),
                     "n_senders": f.get("n_senders"), "n_receivers": f.get("n_receivers"),
                     "first_in_ts": f.get("first_in_ts"), "top_destinations": tops,
                     "hand_behaviour": "", "notes": ""})
    pd.DataFrame(rows).to_csv(HAND_TEMPLATE, index=False)
    res = {"written": True, "n": len(rows)}
    if HAND_FILLED.exists():
        h = pd.read_csv(HAND_FILLED).dropna(subset=["hand_behaviour"])
        h = h[h.hand_behaviour.astype(str).str.strip() != ""].merge(df, on="address")
        if len(h):
            res["scored"] = {
                "n": int(len(h)),
                "model_agreement": round(float((h.hand_behaviour == h.model_behaviour).mean()), 3),
                "model_kappa": round(float(cohen_kappa_score(h.hand_behaviour, h.model_behaviour)), 3),
                "rule_agreement": round(float((h.hand_behaviour == h.rule_behaviour).mean()), 3),
                "rule_kappa": round(float(cohen_kappa_score(h.hand_behaviour, h.rule_behaviour)), 3)}
    return res


def ask_twice(model: str) -> list[dict]:
    from src.ai.agent import ask
    from src.ai.prompts import SYSTEM_CHAT

    skill = (ROOT / "skills" / "ask-it-twice" / "SKILL.md").read_text(encoding="utf-8")
    runs = []
    for variant, system in (("plain_prompt", SYSTEM_CHAT), ("with_skill", SYSTEM_CHAT + "\n\nSkill:\n" + skill)):
        for attempt in (1, 2):
            r = ask(QUESTION, system=system, model=model, max_steps=8)
            nums = [int(x.replace(",", "")) for x in re.findall(r"\b\d{1,3}(?:,\d{3})+\b|\b\d+\b", r["answer"])]
            tool_has = any(re.search(r"\b7,?161\b", c["result_preview"]) for c in r["tool_calls"])
            runs.append({"variant": variant, "attempt": attempt, "answer": r["answer"], "seconds": r.get("seconds"),
                         "answer_has_7161": TARGET in nums, "tool_result_has_7161": tool_has,
                         "queries": [{"tool": c["name"], "arguments": c["arguments"],
                                      "result": c["result_preview"][-300:]} for c in r["tool_calls"]]})
            print(f"ask-it-twice {variant} #{attempt}: 7161 in answer={TARGET in nums} ({r.get('seconds')} s)", flush=True)
    return runs


def fmt_table(d: pd.DataFrame) -> str:
    cols = list(d.columns)
    out = ["| " + " | ".join(map(str, cols)) + " |", "|" + "---|" * len(cols)]
    for _, r in d.iterrows():
        out.append("| " + " | ".join("" if pd.isna(v) else str(v) for v in r.values) + " |")
    return "\n".join(out)


def write_doc(model: str, df: pd.DataFrame, meta: dict, beh: dict, hand: dict, asks: list[dict] | None) -> dict:
    n = len(df)
    zero = int((df.n_errors == 0).sum()) if n else 0
    err = {k: int((df[k] == False).sum()) for k in FIELDS if k in df} if n else {}  # noqa: E712
    checked = {k: int(df[k].notna().sum()) for k in FIELDS if k in df} if n else {}
    summary = {"model": model, "n_explanations": n, "zero_error": zero, "zero_error_share": round(zero / n, 3) if n else None,
               "errors_by_field": err, "checked_by_field": checked, "neo4j": meta.get("neo4j"),
               "median_seconds": float(df.seconds.median()) if n else None,
               "median_tool_calls": float(df.n_tool_calls.median()) if n else None,
               "behaviour": {k: v for k, v in beh.items() if k != "crosstab"}, "hand_labels": hand}
    L = [f"# AI step validation", "",
         f"Model: `{model}` on CPU through Ollama, reading MongoDB through `mongodb-mcp-server --readOnly`. "
         f"Run {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} UTC by `python -m src.ai.validate`.", "",
         "## (a) Fact check", "",
         f"{n} explanations checked. **{zero} of {n} ({(zero / n if n else 0):.1%}) have zero errors.** "
         f"Neo4j: {meta.get('neo4j')}.", "",
         "Checks: `hops` equals the wallet's min hop (wallet_profiles.features.hop); each consecutive path pair is an "
         "edge in subgraph_edges.parquet and a SENT edge in Neo4j; the path starts at `seed_address`, ends at the "
         "flagged wallet and has `hops` edges; `amount_eth_eq` within 1% of features.eth_eq_in; `seed_address` is "
         "a Bybit seed in seeds.parquet; `first_tainted_ts` within 60 s of features.first_in_ts; `incident_id` names "
         "Bybit; the final JSON parses.", "",
         "| field | checked | errors | error share |", "|---|---|---|---|"]
    for k in FIELDS:
        if k in err:
            L.append(f"| {k} | {checked[k]} | {err[k]} | {err[k] / checked[k]:.1%} |" if checked[k] else f"| {k} | 0 | - | - |")
    if n:
        L += ["", f"Median run time per explanation: {summary['median_seconds']:.0f} s; median tool calls: "
              f"{summary['median_tool_calls']:.0f}.", "",
              "Error count per explanation:", "",
              fmt_table(df.n_errors.value_counts().sort_index().rename_axis("errors").reset_index(name="explanations"))]
    L += ["", "## (b) Behaviour label: model against the rule", ""]
    if beh.get("n"):
        L += [f"{beh['n']} explanations. Agreement **{beh['agreement']:.1%}**, Cohen's kappa **{beh['kappa']:.3f}**. "
              "Rows are the rule label, columns the model label. Rules: `src/ai/prompts.py` BEHAVIOUR_RULES.", "",
              fmt_table(beh["crosstab"].reset_index().rename(columns={"rule_behaviour": "rule \\ model"}))]
    L += ["", "## (c) Hand labels", "",
          f"`docs/hand_labels_template.csv` holds {hand.get('n', 0)} alerts drawn at random (seed 7) from the "
          "explained set. It shows facts only (features, top destinations, Etherscan link) and no model or rule label. "
          "Fill `hand_behaviour` with one of " + ", ".join(f"`{b}`" for b in BEHAVIOURS) +
          ", save as `docs/hand_labels.csv`, and re-run `python -m src.ai.validate --skip-ask`."]
    if hand.get("scored"):
        s = hand["scored"]
        L += ["", f"Scored {s['n']} hand labels: model agreement {s['model_agreement']:.1%} (kappa {s['model_kappa']:.3f}); "
              f"rule agreement {s['rule_agreement']:.1%} (kappa {s['rule_kappa']:.3f})."]
    else:
        L += ["", "Not scored yet (no filled sheet)."]
    if asks is not None:
        ok = sum(a["answer_has_7161"] for a in asks)
        summary["ask_it_twice"] = [{k: v for k, v in a.items() if k != "queries"} for a in asks]
        L += ["", "## (d) Ask-it-twice through MCP", "",
              f"Question: \"{QUESTION}\" Expected {TARGET:,} (BigQuery, DuckDB, Cypher and MQL `$graphLookup` agree). "
              f"**{ok} of {len(asks)} runs answered {TARGET:,}.**", "",
              "| variant | attempt | 7,161 in answer | 7,161 in a tool result | seconds |", "|---|---|---|---|---|"]
        for a in asks:
            L.append(f"| {a['variant']} | {a['attempt']} | {a['answer_has_7161']} | {a['tool_result_has_7161']} | {a['seconds']} |")
        for a in asks:
            L += ["", f"### {a['variant']} #{a['attempt']}", "", "Answer: " + a["answer"].strip().replace("\n", " ")[:600], "",
                  "Queries the model wrote:", "", "```json"]
            for q in a["queries"]:
                L.append(json.dumps({"tool": q["tool"], "arguments": q["arguments"]}, default=str))
            L.append("```")
    DOC.write_text("\n".join(L) + "\n", encoding="utf-8")
    return summary


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", default=None)
    ap.add_argument("--skip-ask", action="store_true")
    a = ap.parse_args()
    model = a.model or ollama_model()
    db = writer_db()
    df, meta = fact_check(db, model)
    OUT.mkdir(exist_ok=True)
    df.to_csv(OUT / "fact_check.csv", index=False)
    beh = behaviour_agreement(df)
    hand = hand_sheet(db, df)
    asks = None
    prev = OUT / "ask_it_twice.json"
    if not a.skip_ask:
        asks = ask_twice(model)
        prev.write_text(json.dumps(asks, indent=2, default=str))
    elif prev.exists():
        asks = json.loads(prev.read_text())
    summary = write_doc(model, df, meta, beh, hand, asks)
    (OUT / "validation.json").write_text(json.dumps(summary, indent=2, default=str))
    print(json.dumps({k: v for k, v in summary.items() if k != "ask_it_twice"}, indent=2, default=str))


if __name__ == "__main__":
    main()
