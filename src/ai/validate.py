"""Validate the AI step. Writes docs/ai_validation.md and src/ai/out/validation.json.

(a) Fact check of every model explanation in aml.explanations against graph facts:
    hops = features.hop (min hop from the Bybit seeds), every consecutive path pair is an edge in
    data/parquet/subgraph_edges.parquet and a SENT edge in Neo4j (if reachable at NEO4J_*),
    path runs seed -> flagged wallet with `hops` edges, amount_eth_eq within 1% of features.eth_eq_in,
    seed_address is a Bybit seed in data/parquet/seeds.parquet, first_tainted_ts within 60 s of
    features.first_in_ts, incident_id names Bybit.
    Narrative checks: every number in the narrative appears in the facts block (1%), and the hop count it states
    equals features.hop.
(b) Behaviour: the stored label against rule_behaviour() (facts-first sets it from the rule, so 100% by construction).
(c) Tool-calling models for the live Q&A (src/ai/eval_tool_models.py -> src/ai/out/tool_models.json): ask-it-twice
    (method-only skill, 7,161 kept in this file only) and 3 single-tool demo questions, pass counts, seconds, MQL.

    python -m src.ai.validate --skip-ask   # (a)-(c), reuses src/ai/out/tool_models.json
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
TARGET = 7161
QUESTION = "How many distinct non-seed wallets are within 2 hops of the Bybit seeds?"
FIELDS = ["hops", "path_edges_parquet", "path_edges_neo4j", "path_shape", "amount_eth_eq", "seed_in_labels",
          "first_tainted_ts", "incident_id", "parse", "narrative_numbers", "narrative_hop"]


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


NUM_RE = re.compile(r"(?<![\w.])\d[\d,]*(?:\.\d+)?")
HEX_RE = re.compile(r"0x[0-9a-fA-F]+")


def fact_numbers(obj, acc: list | None = None) -> list[float]:
    """Every number in the facts block, plus the date parts of every timestamp."""
    acc = [] if acc is None else acc
    if isinstance(obj, bool) or obj is None:
        return acc
    if isinstance(obj, (int, float)):
        acc.append(float(obj))
    elif isinstance(obj, dict):
        for v in obj.values():
            fact_numbers(v, acc)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            fact_numbers(v, acc)
    elif isinstance(obj, (str, dt.datetime)):
        t = obj if isinstance(obj, dt.datetime) else (_ts(obj) if re.match(r"^\d{4}-\d{2}-\d{2}", obj) else None)
        if t is not None:
            acc += [t.year, t.month, t.day, t.hour, t.minute, t.second]
    return acc


def narrative_numbers(text: str, facts: dict) -> tuple[list[float], list[float]]:
    """Numbers cited in the narrative and the ones absent from the facts (1% tolerance, or 2-decimal rounding)."""
    t = HEX_RE.sub(" ", text or "")
    cited = []
    for m in NUM_RE.findall(t):
        try:
            cited.append(float(m.replace(",", "")))
        except ValueError:
            pass
    pool = fact_numbers(facts)
    bad = [x for x in cited if not any(abs(x - v) <= max(0.01 * abs(v), 0.005 + 1e-9) for v in pool)]
    return cited, bad


def fact_check(db, model: str | None, mode: str = "facts") -> tuple[pd.DataFrame, dict]:
    q = {"placeholder": False, "mode": mode}
    if model:
        q["model"] = model
    ex = list(db.explanations.find(q))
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
             "n_tool_calls": e.get("n_tool_calls"), "seconds": e.get("seconds"), "model": e.get("model")}
        hop_said = [int(x) for x in re.findall(r"\b(\d+)[- ]hops?\b", e.get("narrative") or "")]
        r["narrative_hop"] = (all(h == f.get("hop") for h in hop_said)) if e.get("facts") else None
        cited, bad = narrative_numbers(e.get("narrative") or "", e.get("facts") or {})
        r["narrative_n_numbers"], r["narrative_n_bad"] = len(cited), len(bad)
        r["narrative_bad_numbers"] = ";".join(f"{x:g}" for x in bad)
        r["narrative_numbers"] = (len(bad) == 0) if e.get("facts") else None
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
            "narrative_bad_numbers": r["narrative_bad_numbers"],
            "behaviour_matches_rule": r["model_behaviour"] == r["rule_behaviour"],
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


def fmt_table(d: pd.DataFrame) -> str:
    cols = list(d.columns)
    out = ["| " + " | ".join(map(str, cols)) + " |", "|" + "---|" * len(cols)]
    for _, r in d.iterrows():
        out.append("| " + " | ".join("" if pd.isna(v) else str(v) for v in r.values) + " |")
    return "\n".join(out)


def write_doc(mode: str, df: pd.DataFrame, meta: dict, beh: dict, tools: dict | None) -> dict:
    n = len(df)
    models = sorted(df.model.dropna().unique()) if n else []
    model = ", ".join(models) or "-"
    zero = int((df.n_errors == 0).sum()) if n else 0
    zero_facts = int((df[[k for k in FIELDS if not k.startswith("narrative")]].fillna(True) == True).all(axis=1).sum()) if n else 0  # noqa: E712
    err = {k: int((df[k] == False).sum()) for k in FIELDS if k in df} if n else {}  # noqa: E712
    checked = {k: int(df[k].notna().sum()) for k in FIELDS if k in df} if n else {}
    n_num = int(df.narrative_n_numbers.sum()) if n else 0
    n_bad = int(df.narrative_n_bad.sum()) if n else 0
    sec = df.seconds.dropna() if n else pd.Series(dtype=float)
    summary = {"mode": mode, "model": model, "n_explanations": n, "zero_error": zero,
               "zero_error_share": round(zero / n, 3) if n else None, "zero_fact_error": zero_facts,
               "errors_by_field": err, "checked_by_field": checked, "neo4j": meta.get("neo4j"),
               "narrative_numbers_cited": n_num, "narrative_numbers_hallucinated": n_bad,
               "hallucinated_number_rate": round(n_bad / n_num, 3) if n_num else None,
               "narratives_with_hallucinated_number": int((df.narrative_n_bad > 0).sum()) if n else 0,
               "seconds": {"median": float(sec.median()), "mean": round(float(sec.mean()), 1),
                           "p90": float(sec.quantile(0.9)), "max": float(sec.max()), "total": round(float(sec.sum()), 1)}
               if len(sec) else None,
               "median_tool_calls": float(df.n_tool_calls.median()) if n else None,
               "behaviour": {k: v for k, v in beh.items() if k != "crosstab"}}
    L = ["# AI step validation", "",
         f"Model: `{model}` on CPU through Ollama. Mode: `{mode}` (facts-first: code reads the facts through "
         "`mongodb-mcp-server --readOnly` and copies them into the output; the model writes `behaviour` and "
         f"`narrative`). Run {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} UTC by `python -m src.ai.validate`.", ""]
    if n:
        s = summary["seconds"]
        L += ["## Summary", "", "| metric | value |", "|---|---|",
              f"| explanations checked | {n} |",
              f"| zero errors on all checks | {zero} of {n} ({zero / n:.1%}) |",
              f"| zero errors on fact fields (narrative excluded) | {zero_facts} of {n} ({zero_facts / n:.1%}) |",
              f"| numbers cited in narratives | {n_num} |",
              f"| numbers absent from the facts (hallucinated) | {n_bad} ({(n_bad / n_num if n_num else 0):.1%}) |",
              f"| narratives with at least one hallucinated number | {summary['narratives_with_hallucinated_number']} of {n} |",
              f"| behaviour agreement with rule label | {beh.get('agreement', 0):.1%} (kappa {beh.get('kappa', 0):.3f}) |",
              f"| seconds per alert, median / mean / p90 / max | {s['median']:.1f} / {s['mean']:.1f} / {s['p90']:.1f} / {s['max']:.1f} |",
              f"| MCP tool calls per alert, median | {summary['median_tool_calls']:.0f} |", ""]
    L += ["## (a) Fact check", "",
          f"Neo4j: {meta.get('neo4j')}.", "",
          "Checks: `hops` equals the wallet's min hop (wallet_profiles.features.hop); each consecutive path pair is an "
          "edge in subgraph_edges.parquet and a SENT edge in Neo4j; the path starts at `seed_address`, ends at the "
          "flagged wallet and has `hops` edges; `amount_eth_eq` within 1% of features.eth_eq_in; `seed_address` is "
          "a Bybit seed in seeds.parquet; `first_tainted_ts` within 60 s of features.first_in_ts; `incident_id` names "
          "Bybit; the model JSON parses; `narrative_numbers`: every number in the narrative appears in the facts block "
          "(within 1%, or equal after rounding to 2 decimals; timestamps count as their year, month, day, hour, "
          "minute and second; addresses are skipped).", "",
          "| field | checked | errors | error share |", "|---|---|---|---|"]
    for k in FIELDS:
        if k in err:
            L.append(f"| {k} | {checked[k]} | {err[k]} | {err[k] / checked[k]:.1%} |" if checked[k] else f"| {k} | 0 | - | - |")
    if n:
        L += ["", "Error count per explanation:", "",
              fmt_table(df.n_errors.value_counts().sort_index().rename_axis("errors").reset_index(name="explanations"))]
        bad = df[df.narrative_n_bad > 0][["address", "narrative_bad_numbers"]].head(15)
        if len(bad):
            L += ["", "Narrative numbers absent from the facts (first 15 explanations with any):", "",
                  fmt_table(bad.assign(address=bad.address.str[:12]))]
    L += ["", "## (b) Behaviour label", "",
          "In facts-first mode code sets `behaviour` from `rule_behaviour()` (`src/ai/prompts.py`, thresholds in "
          "`skills/aml-alert-triage/SKILL.md`) on the facts read through MCP. Labels come from the rules and from the "
          "wallet classifier (`src/ai/classify_wallets.py`); the model writes the narrative only. "
          f"Stored label equals the rule label on {beh.get('agreement', 0):.0%} of {beh.get('n', 0)} explanations "
          "(by construction).", ""]
    if beh.get("n"):
        L += ["Label counts:", "", fmt_table(pd.Series(beh["rule_counts"]).rename_axis("behaviour").reset_index(name="explanations"))]
    if tools:
        summary["tool_models"] = tools.get("summary")
        L += ["", "## (c) Tool-calling models for the live Q&A", "",
              f"Run {tools.get('run_at', '')} by `python -m src.ai.eval_tool_models`. Free-form agent (`src/ai/agent.py`) "
              "with the read-only MCP tools, temperature 0, qwen3 thinking off (`think: false`). Ask-it-twice uses the "
              "method-only skill (`skills/ask-it-twice/SKILL.md`); 7,161 appears in no prompt.", "",
              "| model | question | tries | passed | median seconds |", "|---|---|---|---|---|"]
        for r in tools["summary"]:
            L.append(f"| {r['model']} | {r['question']} | {r['tries']} | {r['passed']} | {r['median_seconds']} |")
        L += ["", "Pass rules: ask-it-twice answer contains 7,161; risk question answer contains 832; profile question "
              "answer contains the wallet's hop and eth_eq_in from wallet_profiles; alert-type question answer contains "
              "every alert_type count from a `$group` on aml.alerts.", ""]
        for run in tools["runs"]:
            L += [f"### {run['model']} / {run['question']} #{run['attempt']} ({run['seconds']} s, passed {run['passed']})", "",
                  "Answer: " + (run["answer"] or "(empty)").strip().replace("\n", " ")[:500], "", "MQL the model wrote:", "", "```json"]
            L += [json.dumps({"tool": q["tool"], "arguments": q["arguments"]}, default=str) for q in run["queries"]] or ["(no tool call)"]
            L.append("```")
            L.append("")
    DOC.write_text("\n".join(L) + "\n", encoding="utf-8")
    return summary


def main() -> None:
    import sys

    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", default=None, help="filter explanations by model (default: all models in the mode)")
    ap.add_argument("--mode", default="facts", choices=["facts", "guided", "agentic"])
    ap.add_argument("--skip-ask", action="store_true", help="kept for old commands; tool-model runs live in eval_tool_models")
    a = ap.parse_args()
    db = writer_db()
    df, meta = fact_check(db, a.model, a.mode)
    OUT.mkdir(exist_ok=True)
    df.to_csv(OUT / "fact_check.csv", index=False)
    beh = behaviour_agreement(df)
    tf = OUT / "tool_models.json"
    tools = json.loads(tf.read_text(encoding="utf-8")) if tf.exists() else None
    summary = write_doc(a.mode, df, meta, beh, tools)
    (OUT / "validation.json").write_text(json.dumps(summary, indent=2, default=str))
    print(json.dumps({k: v for k, v in summary.items() if k != "tool_models"}, indent=2, default=str))


if __name__ == "__main__":
    main()
