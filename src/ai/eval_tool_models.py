"""Compare local models for the live Q&A demo: free-form tool calling over the read-only MongoDB MCP server.

Questions (truth computed by pymongo at run time, never put in a prompt):
  ask_it_twice : "How many distinct non-seed wallets are within 2 hops of the Bybit seeds?" -> 7,161
                 (system prompt = SYSTEM_CHAT + skills/ask-it-twice/SKILL.md, method guidance only)
  risk_832     : "How many wallets have risk_score >= 0.9?" -> count in wallet_profiles
  profile      : "Show the alert and profile for wallet 0x36ed..." -> answer cites the wallet's eth_eq_in and
                 the model queried aml.alerts
  alert_types  : "How many alerts by alert_type?" -> every count of a $group on aml.alerts

    python -m src.ai.eval_tool_models --models qwen3:4b,qwen3:8b --tries 3
Writes src/ai/out/tool_models.json (read by src/ai/validate.py for docs/ai_validation.md).
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import statistics
from pathlib import Path

from src.ai.agent import ask
from src.ai.explain_alerts import writer_db
from src.ai.prompts import SYSTEM_CHAT

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "src" / "ai" / "out" / "tool_models.json"
WALLET = "0x36ed3c0213565530c35115d93a80f9c04d94e4cb"
TARGET_2HOP = 7161  # BigQuery, DuckDB, Spark SQL, Cypher and MQL agree; kept out of every prompt


def nums(text: str) -> set[float]:
    return {float(x.replace(",", "")) for x in re.findall(r"\d[\d,]*(?:\.\d+)?", text or "")}


def truths(db) -> dict:
    f = db.wallet_profiles.find_one({"_id": WALLET}, {"features": 1})["features"]
    return {"risk": db.wallet_profiles.count_documents({"features.risk_score": {"$gte": 0.9}}),
            "eth_in": float(f["eth_eq_in"]),
            "types": {d["_id"]: d["n"] for d in db.alerts.aggregate([{"$group": {"_id": "$alert_type", "n": {"$sum": 1}}}])}}


def questions(t: dict) -> list[dict]:
    skill = (ROOT / "skills" / "ask-it-twice" / "SKILL.md").read_text(encoding="utf-8")
    return [
        {"key": "ask_it_twice", "q": "How many distinct non-seed wallets are within 2 hops of the Bybit seeds?",
         "system": SYSTEM_CHAT + "\n\nSkill:\n" + skill, "check": lambda r: TARGET_2HOP in nums(r["answer"])},
        {"key": "risk_832", "q": "How many wallets have risk_score >= 0.9?", "system": SYSTEM_CHAT,
         "check": lambda r: float(t["risk"]) in nums(r["answer"])},
        {"key": "profile", "q": f"Show the alert and profile for wallet {WALLET}", "system": SYSTEM_CHAT,
         "check": lambda r: any(abs(x - t["eth_in"]) <= 0.01 * t["eth_in"] for x in nums(r["answer"]))
         and any(str(c["arguments"].get("collection")) == "alerts" for c in r["tool_calls"])},
        {"key": "alert_types", "q": "How many alerts by alert_type?", "system": SYSTEM_CHAT,
         "check": lambda r: all(float(v) in nums(r["answer"]) for v in t["types"].values())},
    ]


def main() -> None:
    import sys

    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser()
    ap.add_argument("--models", default="qwen3:4b,qwen3:8b")
    ap.add_argument("--tries", type=int, default=3, help="tries for ask-it-twice; demo questions run once")
    ap.add_argument("--max-seconds", type=float, default=0, help="skip a model's remaining runs once one answer exceeds this")
    a = ap.parse_args()
    db = writer_db()
    t = truths(db)
    runs, summary = [], []
    for m in [x.strip() for x in a.models.split(",")]:
        for qd in questions(t):
            n_try = a.tries if qd["key"] == "ask_it_twice" else 1
            res = []
            for k in range(1, n_try + 1):
                r = ask(qd["q"], system=qd["system"], model=m, max_steps=6)
                ok = bool(qd["check"](r))
                run = {"model": m, "question": qd["key"], "attempt": k, "passed": ok, "seconds": r.get("seconds"),
                       "answer": r["answer"], "queries": [{"tool": c["name"], "arguments": c["arguments"],
                                                           "result": c["result_preview"][-200:]} for c in r["tool_calls"]]}
                runs.append(run)
                res.append(run)
                print(f"{m} {qd['key']} #{k}: passed={ok} {r.get('seconds')} s, {len(r['tool_calls'])} tool calls", flush=True)
            summary.append({"model": m, "question": qd["key"], "tries": len(res), "passed": sum(x["passed"] for x in res),
                            "median_seconds": round(statistics.median(x["seconds"] or 0 for x in res), 1)})
    OUT.write_text(json.dumps({"run_at": f"{dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} UTC", "truth": t,
                               "summary": summary, "runs": runs}, indent=2, default=str), encoding="utf-8")
    for s in summary:
        print(s)


if __name__ == "__main__":
    main()
