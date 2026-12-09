"""Public entry point for the dashboard (W5) and the CLI.

    from src.ai.agent import ask
    r = ask("How many wallets have risk_score >= 0.9?")
    r["answer"], r["tool_calls"], r["model"]

Runs the local Ollama model with read-only MongoDB MCP tools. Model: OLLAMA_MODEL if set, else DEFAULT_MODEL
(qwen2.5:3b: correct single-tool answers in 42 s on this CPU; qwen3:4b took over 60 s per model step, see
docs/results/w6_ai.md).
"""
from __future__ import annotations

import os
from typing import Callable

from src.ai.mcp_bridge import get_bridge, load_env, run_tool_loop
from src.ai.prompts import SYSTEM_CHAT


DEFAULT_MODEL = "qwen2.5:3b"


def default_model() -> str:
    load_env()
    return os.environ.get("OLLAMA_MODEL") or DEFAULT_MODEL


def ask(question: str, on_event: Callable[[str, dict], None] | None = None, max_steps: int = 8,
        system: str = SYSTEM_CHAT, model: str | None = None) -> dict:
    """Answer one question through MCP. Returns dict(answer, tool_calls, model, seconds)."""
    msgs = [{"role": "system", "content": system}, {"role": "user", "content": question}]
    try:
        r = run_tool_loop(msgs, bridge=get_bridge(), model=model or default_model(), max_steps=max_steps,
                          on_event=on_event)
    except Exception as e:  # noqa: BLE001  (dashboard shows the error instead of crashing)
        return {"answer": f"AI step unavailable: {e}", "tool_calls": [], "model": model or default_model(),
                "seconds": 0.0}
    return {"answer": r["answer"], "tool_calls": r["tool_calls"], "model": r["model"], "seconds": r["seconds"]}
