"""Explain alerts with the local Ollama model over the read-only MongoDB MCP server.

For each alert (one per flagged non-seed wallet, from aml.alerts; if empty, the top watchlist wallets in
aml.wallet_profiles become synthetic alerts):
  1. the model reads the wallet profile and the Bybit edges through MCP tools (find / aggregate / count),
  2. a final call with Ollama `format` = EXPLANATION_SCHEMA returns structured JSON (memo Section 6 fields),
  3. the JSON goes to aml.explanations through a separate pymongo *writer* connection.
     The model only ever has the read-only MCP tools.
W5's placeholder explanations (placeholder: true) are deleted on the first write.

    python -m src.ai.explain_alerts --n 100            # resume-safe: skips alerts already explained by this model
    python -m src.ai.explain_alerts --n 5 --verbose
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import time
from pathlib import Path

from src.ai.mcp_bridge import get_bridge, load_env, ollama_host, ollama_model, run_tool_loop
from src.ai.prompts import EXPLANATION_SCHEMA, FINAL_JSON_INSTRUCTION, SYSTEM_TRIAGE

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "src" / "ai" / "out"
LOG = OUT / "explain_log.jsonl"
LOCAL_URI = "mongodb://localhost:27017/?directConnection=true"


def writer_db():
    from pymongo import MongoClient

    load_env()
    uri = os.environ.get("MONGODB_URI_WRITER") or LOCAL_URI
    return MongoClient(uri, serverSelectionTimeoutMS=10_000, tz_aware=True)["aml"]


def pick_alerts(db, n: int) -> list[dict]:
    """One alert per flagged non-seed wallet, highest risk first. Falls back to synthetic watchlist alerts."""
    bybit = set(db.wallet_profiles.distinct("_id", {"is_seed": False, "incidents.incident_id": "bybit"}))
    if db.alerts.estimated_document_count() > 0:
        pipe = [{"$match": {"watchlist.hop": {"$gte": 1}}},
                {"$sort": {"watchlist.risk_score": -1, "event_time": 1}},
                {"$group": {"_id": "$address", "a": {"$first": "$$ROOT"}}},
                {"$replaceRoot": {"newRoot": "$a"}},
                {"$sort": {"watchlist.risk_score": -1, "_id": 1}}]
        al = [a for a in db.alerts.aggregate(pipe) if a["address"] in bybit][:n]
        if al:
            return [{"alert_id": a["_id"], "address": a["address"], "alert_type": a.get("alert_type"),
                     "source": a.get("source"), "event_time": a.get("event_time"),
                     "counterparty": a.get("counterparty"), "tx_hash": a.get("tx_hash"),
                     "category": (a.get("watchlist") or {}).get("category")} for a in al]
    ws = db.wallet_profiles.find({"is_seed": False, "incidents.incident_id": "bybit"}, {"features.risk_score": 1, "features.seed_category": 1}) \
        .sort([("features.risk_score", -1), ("_id", 1)]).limit(n)
    return [{"alert_id": f"watchlist:{w['_id']}", "address": w["_id"], "alert_type": "WATCHLIST",
             "source": "synthetic", "category": w["features"].get("seed_category")} for w in ws]


def explain_one(alert: dict, bridge, model: str, verbose: bool = False, max_steps: int = 8) -> dict:
    import ollama

    ev = None
    if verbose:
        def ev(kind, p):  # noqa: E306
            if kind == "tool_call":
                print(f"    -> {p['name']} {json.dumps(p['arguments'], default=str)[:220]}", flush=True)
    alert_view = {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in alert.items()}
    user = (f"Alert: {json.dumps(alert_view, default=str)}\n"
            f"Explain why wallet {alert['address']} was flagged. Follow the steps. Use the tools.")
    msgs = [{"role": "system", "content": SYSTEM_TRIAGE}, {"role": "user", "content": user}]
    t0 = time.time()
    loop = run_tool_loop(msgs, bridge=bridge, model=model, max_steps=max_steps, on_event=ev)
    msgs = loop["messages"] + [{"role": "user", "content": FINAL_JSON_INSTRUCTION +
                                f" alert_id is \"{alert['alert_id']}\"."}]
    client = ollama.Client(host=ollama_host())
    resp = client.chat(model=model, messages=msgs, format=EXPLANATION_SCHEMA,
                       options={"temperature": 0, "num_ctx": 8192})
    raw = resp.message.content or "{}"
    try:
        out = json.loads(raw)
        parse_ok = True
    except json.JSONDecodeError:
        out, parse_ok = {}, False
    return {"explanation": out, "parse_ok": parse_ok, "raw": raw, "tool_calls": loop["tool_calls"],
            "seconds": round(time.time() - t0, 1), "loop_answer": loop["answer"],
            "eval_tokens": getattr(resp, "eval_count", None), "prompt_tokens": getattr(resp, "prompt_eval_count", None)}


def to_doc(alert: dict, r: dict, model: str) -> dict:
    e = r["explanation"]
    try:
        hop = int(e.get("hops")) if e.get("hops") is not None else None
    except (TypeError, ValueError):
        hop = None
    return {"_id": alert["alert_id"], "address": alert["address"], "alert_type": alert.get("alert_type"),
            "alert_source": alert.get("source"), "category": alert.get("category"),
            "behaviour": e.get("behaviour"), "hop": hop,
            "narrative": e.get("narrative") or "(no narrative returned)",
            "seed_address": e.get("seed_address"), "incident_id": e.get("incident_id"), "path": e.get("path"),
            "amount_eth_eq": e.get("amount_eth_eq"), "first_tainted_ts": e.get("first_tainted_ts"),
            "confidence": e.get("confidence"), "model_json": e, "parse_ok": r["parse_ok"],
            "model": model, "placeholder": False, "engine": "ollama + mongodb-mcp-server --readOnly",
            "tool_calls": [{"name": c["name"], "arguments": json.loads(json.dumps(c["arguments"], default=str)),
                            "error": c["error"]} for c in r["tool_calls"]],
            "n_tool_calls": len(r["tool_calls"]), "seconds": r["seconds"], "validation": None,
            "created_at": dt.datetime.now(dt.timezone.utc)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=100)
    ap.add_argument("--model", default=None)
    ap.add_argument("--verbose", action="store_true")
    ap.add_argument("--redo", action="store_true", help="re-explain alerts already done by this model")
    a = ap.parse_args()
    model = a.model or ollama_model()
    db = writer_db()
    alerts = pick_alerts(db, a.n)
    done = set() if a.redo else set(db.explanations.distinct("_id", {"model": model, "placeholder": False}))
    todo = [x for x in alerts if x["alert_id"] not in done]
    print(f"{len(alerts)} alerts picked, {len(todo)} to explain with {model}", flush=True)
    removed = db.explanations.delete_many({"placeholder": True}).deleted_count
    if removed:
        print(f"removed {removed} placeholder explanations (W5)", flush=True)
    bridge = get_bridge()
    OUT.mkdir(exist_ok=True)
    t_all = time.time()
    for i, al in enumerate(todo, 1):
        try:
            r = explain_one(al, bridge, model, verbose=a.verbose)
        except Exception as e:  # noqa: BLE001
            print(f"[{i}/{len(todo)}] {al['address']} FAILED: {e}", flush=True)
            continue
        doc = to_doc(al, r, model)
        db.explanations.replace_one({"_id": doc["_id"]}, doc, upsert=True)
        with LOG.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({"alert_id": al["alert_id"], "address": al["address"], "model": model,
                                 "seconds": r["seconds"], "parse_ok": r["parse_ok"],
                                 "prompt_tokens": r["prompt_tokens"], "eval_tokens": r["eval_tokens"],
                                 "tool_calls": r["tool_calls"], "explanation": r["explanation"]}, default=str) + "\n")
        e = r["explanation"]
        print(f"[{i}/{len(todo)}] {al['address'][:10]} {e.get('behaviour')} hops={e.get('hops')} "
              f"calls={len(r['tool_calls'])} {r['seconds']} s (elapsed {time.time() - t_all:.0f} s)", flush=True)
    bridge.close()


if __name__ == "__main__":
    main()
