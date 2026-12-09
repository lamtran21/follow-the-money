"""Terminal demo: ask questions, watch the model's MCP tool calls live.

    python -m src.ai.chat                      # interactive
    python -m src.ai.chat "Why was 0x36ed3c0213565530c35115d93a80f9c04d94e4cb flagged?"
"""
from __future__ import annotations

import json
import sys

from src.ai.agent import ask
from src.ai.agent import default_model
from src.ai.mcp_bridge import get_bridge


def _print(kind: str, p: dict) -> None:
    if kind == "tool_call":
        print(f"  -> [{p['step']}] {p['name']} {json.dumps(p['arguments'], default=str)[:300]}", flush=True)
    elif kind == "tool_result":
        prev = p["result_preview"].replace("\n", " ")[:160]
        print(f"     <- {p['result_chars']} chars in {p['seconds']} s: {prev}", flush=True)


def one(q: str) -> None:
    r = ask(q, on_event=_print)
    print(f"\n{r['answer']}\n\n[{r['model']}, {len(r['tool_calls'])} tool calls, {r.get('seconds', 0)} s]\n")


def main() -> None:
    print(f"model {default_model()}; starting MongoDB MCP server (read-only)...", flush=True)
    b = get_bridge()
    print(f"MCP tools on server: {len(b.server_tools)}; exposed: find, aggregate, count, collection-schema, "
          f"list-collections\n", flush=True)
    if len(sys.argv) > 1:
        one(" ".join(sys.argv[1:]))
        return
    while True:
        try:
            q = input("question> ").strip()
        except (EOFError, KeyboardInterrupt):
            break
        if q in ("", "exit", "quit"):
            break
        one(q)


if __name__ == "__main__":
    main()
