"""Benchmark local Ollama models on CPU: tokens/s and one MCP tool-call round trip.

    python -m src.ai.bench_models qwen2.5:7b qwen2.5:3b
Writes src/ai/out/bench_<model>.json.
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import ollama

from src.ai.agent import ask
from src.ai.mcp_bridge import ollama_host

OUT = Path(__file__).resolve().parent / "out"
Q = "How many wallets in wallet_profiles have features.risk_score >= 0.9? Use the count tool."


def bench(model: str) -> dict:
    c = ollama.Client(host=ollama_host())
    c.chat(model=model, messages=[{"role": "user", "content": "hi"}], options={"num_predict": 1})  # load
    r = c.chat(model=model, messages=[{"role": "user", "content": "Explain in about 150 words what a "
                                       "pass-through wallet is in money laundering."}],
               options={"temperature": 0, "num_predict": 200})
    gen_tps = r.eval_count / (r.eval_duration / 1e9)
    pr_tps = r.prompt_eval_count / (r.prompt_eval_duration / 1e9) if r.prompt_eval_duration else None
    t = time.time()
    a = ask(Q, model=model)
    res = {"model": model, "gen_tokens_per_s": round(gen_tps, 2),
           "prompt_tokens_per_s": round(pr_tps, 1) if pr_tps else None,
           "tool_round_trip_s": round(time.time() - t, 1), "tool_calls": [
               {"name": x["name"], "arguments": x["arguments"]} for x in a["tool_calls"]], "answer": a["answer"]}
    OUT.mkdir(exist_ok=True)
    (OUT / f"bench_{model.replace(':', '_').replace('/', '_')}.json").write_text(json.dumps(res, indent=2, default=str))
    print(json.dumps(res, indent=2, default=str), flush=True)
    return res


if __name__ == "__main__":
    for m in sys.argv[1:] or ["qwen2.5:7b"]:
        bench(m)
