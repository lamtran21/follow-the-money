"""Run the dashboard's three example questions through the real agent and save the answers.

    python -m src.ai.record_demo_answers

The Ask the analyst page can show these recorded runs instantly (the model takes about 40 s per answer on CPU).
Typed questions on the page always run live.
"""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

from src.ai.agent import ask

# Same three questions as the buttons on the Ask the analyst page (src/serve/app/app.py, ASK_EXAMPLES).
ASK_EXAMPLES = ["Why was 0x36ed3c0213565530c35115d93a80f9c04d94e4cb flagged?",
                "How many wallets have risk_score >= 0.9?",
                "Which hop-1 wallets sent funds to the THORChain router?"]
OUT = Path(__file__).resolve().parent / "out" / "demo_answers.json"


def main() -> None:
    OUT.parent.mkdir(parents=True, exist_ok=True)
    saved = json.loads(OUT.read_text(encoding="utf-8")) if OUT.exists() else {}
    for q in ASK_EXAMPLES:
        r = ask(q)
        ok = r.get("tool_calls") and not str(r.get("answer", "")).startswith("AI step")
        print(f"[{'ok' if ok else 'FAIL'}] {r.get('seconds', 0):.0f} s  {q}\n    {str(r.get('answer'))[:300]}\n")
        if ok:
            saved[q] = {"answer": r["answer"], "tool_calls": r["tool_calls"], "model": r["model"],
                        "seconds": r.get("seconds"), "ran_at": dt.datetime.now(dt.timezone.utc).isoformat()}
            OUT.write_text(json.dumps(saved, indent=2, default=str), encoding="utf-8")
    print(f"wrote {OUT} ({len(saved)} answers)")


if __name__ == "__main__":
    main()
