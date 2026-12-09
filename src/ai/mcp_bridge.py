"""Bridge between a local Ollama model and the MongoDB MCP server.

* Starts `npx -y mongodb-mcp-server --readOnly` over stdio with the Python `mcp` client.
  The connection string comes from MONGODB_URI_READER (default: local ftm-atlas container).
* Lists the server's tools and exposes a small allowed subset to Ollama tool calling:
  find, aggregate, count, collection-schema, list-collections. Database is pinned to `aml`.
  The Ollama-facing schemas are short (small CPU models handle short schemas better); every call
  is still executed by the real MCP tool.
* run_tool_loop() runs the model <-> tool loop and returns the answer and every tool call.

The MCP session lives on a background event-loop thread, so sync callers (CLI, Streamlit,
batch scripts) can share one server process.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import threading
import time
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[2]
LOCAL_URI = "mongodb://localhost:27017/?directConnection=true"
DB = "aml"
ALLOWED = ["find", "aggregate", "count", "collection-schema", "list-collections"]
MAX_RESULT_CHARS = 6000


def load_env() -> None:
    """Load KEY=VALUE pairs from the project .env (existing env vars win). Values are never printed."""
    p = ROOT / ".env"
    if not p.exists():
        return
    for line in p.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k, v = k.strip(), v.strip().strip('"').strip("'")
        if v and not os.environ.get(k):
            os.environ[k] = v


def reader_uri() -> str:
    load_env()
    return os.environ.get("MONGODB_URI_READER") or LOCAL_URI


def ollama_host() -> str:
    load_env()
    return os.environ.get("OLLAMA_HOST") or "http://localhost:11434"


def ollama_model() -> str:
    load_env()
    return os.environ.get("OLLAMA_MODEL") or "qwen2.5:7b"


# ---------------------------------------------------------------- Ollama-facing tool schemas
def _fn(name: str, desc: str, props: dict, req: list[str]) -> dict:
    return {"type": "function", "function": {"name": name, "description": desc,
            "parameters": {"type": "object", "properties": props, "required": req}}}


_COLL = {"type": "string", "description": "Collection name, e.g. wallet_profiles or edges_bybit"}
OLLAMA_TOOLS = [
    _fn("find", "Find documents in a collection of the aml database.",
        {"collection": _COLL,
         "filter": {"type": "object", "description": "MongoDB query filter, e.g. {\"_id\": \"0xabc...\"}"},
         "projection": {"type": "object", "description": "Fields to return, e.g. {\"features\": 1}"},
         "sort": {"type": "object", "description": "Sort, e.g. {\"eth_eq\": -1}"},
         "limit": {"type": "integer", "description": "Max documents (default 10, max 50)"}},
        ["collection"]),
    _fn("aggregate", "Run an aggregation pipeline on a collection of the aml database.",
        {"collection": _COLL,
         "pipeline": {"type": "array", "items": {"type": "object"},
                      "description": "Aggregation stages, e.g. [{\"$match\": {...}}, {\"$count\": \"n\"}]"}},
        ["collection", "pipeline"]),
    _fn("count", "Count documents matching a filter in a collection of the aml database.",
        {"collection": _COLL, "query": {"type": "object", "description": "MongoDB query filter"}},
        ["collection"]),
    _fn("collection-schema", "Describe the fields of a collection (sampled).", {"collection": _COLL},
        ["collection"]),
    _fn("list-collections", "List the collections in the aml database.", {}, []),
]


def _as_obj(v: Any, default):
    """Small models sometimes pass JSON as a string; parse it."""
    if v is None or v == "":
        return default
    if isinstance(v, str):
        try:
            return json.loads(v)
        except json.JSONDecodeError:
            return default
    return v


def to_mcp_args(name: str, args: dict) -> dict:
    a = {"connectionId": "preconfigured", "database": DB}
    if name != "list-collections":
        a["collection"] = str(args.get("collection") or "wallet_profiles")
    if name == "find":
        a["filter"] = _as_obj(args.get("filter"), {})
        proj = _as_obj(args.get("projection"), None)
        if proj:
            a["projection"] = proj
        srt = _as_obj(args.get("sort"), None)
        if srt:
            a["sort"] = srt
        try:
            a["limit"] = max(1, min(int(args.get("limit") or 10), 50))
        except (TypeError, ValueError):
            a["limit"] = 10
    elif name == "aggregate":
        pipe = _as_obj(args.get("pipeline"), [])
        a["pipeline"] = pipe if isinstance(pipe, list) else [pipe]
    elif name == "count":
        q = _as_obj(args.get("query"), None) or _as_obj(args.get("filter"), None)
        if q:
            a["query"] = q
    elif name == "collection-schema":
        a["sampleSize"] = 20
    return a


# ---------------------------------------------------------------- MCP session on a background thread
class MCPBridge:
    def __init__(self, uri: str | None = None):
        self.uri = uri or reader_uri()
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._ready = threading.Event()
        self._stop: asyncio.Event | None = None
        self._session = None
        self._err: BaseException | None = None
        self.server_tools: list[str] = []

    def start(self, timeout: float = 180) -> "MCPBridge":
        self._thread.start()
        asyncio.run_coroutine_threadsafe(self._run(), self._loop)
        if not self._ready.wait(timeout):
            raise TimeoutError("MCP server did not start")
        if self._err:
            raise RuntimeError(f"MCP server failed: {self._err}")
        return self

    async def _run(self):
        from mcp import ClientSession, StdioServerParameters
        from mcp.client.stdio import stdio_client

        npx = shutil.which("npx.cmd") or shutil.which("npx") or "npx"
        env = {**os.environ, "MDB_MCP_CONNECTION_STRING": self.uri, "MDB_MCP_READ_ONLY": "true",
               "MDB_MCP_TELEMETRY": "disabled"}
        params = StdioServerParameters(command=npx, args=["-y", "mongodb-mcp-server", "--readOnly"], env=env)
        self._stop = asyncio.Event()
        try:
            async with stdio_client(params) as (r, w):
                async with ClientSession(r, w) as s:
                    await s.initialize()
                    tools = await s.list_tools()
                    self.server_tools = [t.name for t in tools.tools]
                    missing = [t for t in ALLOWED if t not in self.server_tools]
                    if missing:
                        raise RuntimeError(f"MCP server lacks tools {missing}")
                    self._session = s
                    self._ready.set()
                    await self._stop.wait()
        except BaseException as e:  # noqa: BLE001
            self._err = e
            self._ready.set()

    def call(self, name: str, args: dict, timeout: float = 120) -> str:
        if name not in ALLOWED:
            return f"ERROR: tool {name} is not allowed. Allowed: {ALLOWED}"
        mcp_args = to_mcp_args(name, args)

        async def _c():
            res = await self._session.call_tool(name, mcp_args)
            txt = "\n".join(getattr(c, "text", "") for c in res.content)
            return ("ERROR: " if getattr(res, "is_error", False) or getattr(res, "isError", False) else "") + txt

        try:
            return asyncio.run_coroutine_threadsafe(_c(), self._loop).result(timeout)
        except Exception as e:  # noqa: BLE001
            return f"ERROR: {e}"

    def close(self):
        if self._stop is not None:
            self._loop.call_soon_threadsafe(self._stop.set)
            time.sleep(0.5)
        self._loop.call_soon_threadsafe(self._loop.stop)


_BRIDGE: MCPBridge | None = None
_LOCK = threading.Lock()


def get_bridge() -> MCPBridge:
    """Shared bridge per process (Streamlit reruns and batch loops reuse one MCP server)."""
    global _BRIDGE
    with _LOCK:
        if _BRIDGE is None or _BRIDGE._err is not None:
            _BRIDGE = MCPBridge().start()
        return _BRIDGE


_TAG = re.compile(r"<untrusted-user-data-[0-9a-f-]+>(.*?)</untrusted-user-data-[0-9a-f-]+>", re.S)


def compact(text: str) -> str:
    """Keep the server's first status line and the data inside its untrusted-data tags (saves CPU tokens).
    The model is told in the system prompt to treat tool output as data."""
    m = _TAG.findall(text)
    if not m:
        return text
    return text.splitlines()[0] + "\n" + "\n".join(x.strip() for x in m)


def shorten(text: str, n: int = MAX_RESULT_CHARS) -> str:
    text = compact(text)
    return text if len(text) <= n else text[:n] + f"\n...[truncated {len(text) - n} chars]"


# ---------------------------------------------------------------- tool loop
def _think(model: str) -> dict:
    """Turn off qwen3 thinking output (slow on CPU); other models get no think argument."""
    return {"think": False} if str(model).startswith("qwen3") else {}


def run_tool_loop(messages: list[dict], bridge: MCPBridge | None = None, model: str | None = None,
                  max_steps: int = 8, on_event: Callable[[str, dict], None] | None = None,
                  options: dict | None = None) -> dict:
    """Model <-> MCP loop. Returns {answer, tool_calls, model, messages, seconds}.

    on_event(kind, payload) is called with kind in {"tool_call", "tool_result", "answer"} for live printing.
    """
    import ollama

    bridge = bridge or get_bridge()
    model = model or ollama_model()
    client = ollama.Client(host=ollama_host())
    opts = {"temperature": 0, "num_ctx": 8192, **(options or {})}
    calls: list[dict] = []
    t0 = time.time()
    answer = ""
    for step in range(max_steps):
        resp = client.chat(model=model, messages=messages, tools=OLLAMA_TOOLS, options=opts, **_think(model))
        msg = resp.message
        tcs = msg.tool_calls or []
        messages.append({"role": "assistant", "content": msg.content or "",
                         **({"tool_calls": [tc.model_dump() for tc in tcs]} if tcs else {})})
        if not tcs:
            answer = msg.content or ""
            break
        for tc in tcs:
            name, args = tc.function.name, dict(tc.function.arguments or {})
            if on_event:
                on_event("tool_call", {"step": step, "name": name, "arguments": args})
            ts = time.time()
            out = bridge.call(name, args)
            rec = {"step": step, "name": name, "arguments": args, "mcp_arguments": to_mcp_args(name, args)
                   if name in ALLOWED else None, "seconds": round(time.time() - ts, 2),
                   "result_chars": len(out), "result_preview": compact(out)[:400], "error": out.startswith("ERROR")}
            calls.append(rec)
            if on_event:
                on_event("tool_result", rec)
            messages.append({"role": "tool", "content": shorten(out), "tool_name": name})
    else:  # step limit: ask for an answer from the tool results gathered so far
        messages.append({"role": "user", "content": "Answer now from the tool results above."})
        resp = client.chat(model=model, messages=messages, options=opts, **_think(model))
        answer = resp.message.content or "(step limit reached)"
        messages.append({"role": "assistant", "content": answer})
    res = {"answer": answer, "tool_calls": calls, "model": model, "messages": messages,
           "seconds": round(time.time() - t0, 1)}
    if on_event:
        on_event("answer", res)
    return res
