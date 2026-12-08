"""Live Ethereum listener: newHeads (WebSocket) -> block + token logs (HTTP) -> Kafka.

    export ETH_WS_URL=wss://eth-mainnet.g.alchemy.com/v2/<KEY>      # or wss://ethereum-rpc.publicnode.com
    export ETH_HTTP_URL=https://eth-mainnet.g.alchemy.com/v2/<KEY>  # or https://ethereum-rpc.publicnode.com
    python src/streaming/live_listener.py [--bootstrap localhost:19092] [--max-blocks 20] [--run-minutes 25]

Per new head (2 HTTP calls per block):
  1. eth_getBlockByHash(hash, full=true) -> native ETH edges: top-level txs with value > 0
     (asset='ETH', edge_id = tx_hash + ':' since the root call has trace_address '').
  2. eth_getLogs({blockHash, address=[8 whitelisted tokens], topics=[Transfer]}) -> token edges
     (edge_id = tx_hash + ':log' + log_index). Zero-value transfers are dropped (bronze rule).

Known limit: internal ETH transfers (ETH moved by contract calls) need traces
(trace_block / debug_traceBlockByHash). The Alchemy free tier and public nodes do
not serve them, so live native-ETH coverage is top-level txs only. Batch bronze
(BigQuery traces) covers internal transfers.

Reorg handling. A ring buffer keeps (height -> block hash) for the last --reorg-depth
blocks. On each head:
  * same height, same hash   -> duplicate notification, skipped
  * parent hash != stored hash of height-1 -> reorg: walk back by number, refetch the
    canonical blocks until the parent matches, republish them
  * height gap (missed heads, WS reconnect) -> backfill the missing heights by number
Every message carries block_hash. Orphaned edges stay in Kafka and the bronze
archive. They are flagged in the log (orphaned edge count) and silver drops edges
whose block_hash is not canonical. Message key = tx_hash and every edge has an
edge_id, so downstream upserts are idempotent.

Health log every --health-every seconds: blocks/min, edges/min, head lag
(now - block timestamp) mean/max, fetch time, RPC errors, reorgs, backfills,
Kafka delivery errors. The same numbers go to --metrics-file as JSON lines.
"""
from __future__ import annotations

import argparse
import asyncio
import collections
import datetime as dt
import json
import logging
import os
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from edge_schema import DEFAULT_BOOTSTRAP, TOPIC, edge_to_json  # noqa: E402

log = logging.getLogger("live_listener")

# The 8 whitelisted assets (findings F6). lowercase contract -> (symbol, decimals).
# Decimals checked with eth_call decimals() on mainnet, 2026-12-08.
TOKENS = {
    "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2": ("WETH", 18),
    "0xdac17f958d2ee523a2206206994597c13d831ec7": ("USDT", 6),
    "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48": ("USDC", 6),
    "0x6b175474e89094c44da98b954eedeac495271d0f": ("DAI", 18),
    "0xae7ab96520de3a18e5e111b5eaab095312d7fe84": ("stETH", 18),
    "0x7f39c581f595b53c5cb19bd0b3f8da6c935e2ca0": ("wstETH", 18),
    "0xd5f7838f5c461feff7fe49ea5ebaf7728bb0adfa": ("mETH", 18),
    "0xe6829d9a7ee3040e1276fa75293bde931859e8fa": ("cmETH", 18),
}
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"


def block_to_edges(block: dict) -> list[dict]:
    """Native ETH edges from top-level transactions with value > 0."""
    ts = dt.datetime.fromtimestamp(int(block["timestamp"], 16), tz=dt.timezone.utc)
    number = int(block["number"], 16)
    bhash = block["hash"].lower()
    edges = []
    for tx in block.get("transactions", []):
        to = (tx.get("to") or "").lower()
        if not to:  # contract creation
            continue
        value = int(tx.get("value", "0x0"), 16)
        if value > 0:
            h = tx["hash"].lower()
            edges.append(dict(tx_hash=h, edge_id=f"{h}:", block_timestamp=ts, block_number=number,
                              block_hash=bhash, from_address=(tx.get("from") or "").lower(),
                              to_address=to, asset="ETH", asset_symbol="ETH",
                              amount=value / 1e18, source_table="live_block"))
    return edges


def logs_to_edges(logs: list[dict], block: dict) -> list[dict]:
    """Token edges from ERC-20 Transfer logs of the whitelisted contracts."""
    ts = dt.datetime.fromtimestamp(int(block["timestamp"], 16), tz=dt.timezone.utc)
    number = int(block["number"], 16)
    bhash = block["hash"].lower()
    edges = []
    for lg in logs:
        addr = lg["address"].lower()
        topics = lg.get("topics") or []
        if addr not in TOKENS or len(topics) != 3 or topics[0].lower() != TRANSFER_TOPIC:
            continue  # ERC-721 style (4 topics) or foreign log
        if lg.get("removed"):
            continue
        raw = int(lg.get("data") or "0x0", 16) if (lg.get("data") or "0x") != "0x" else 0
        if raw == 0:
            continue
        sym, dec = TOKENS[addr]
        h = lg["transactionHash"].lower()
        edges.append(dict(tx_hash=h, edge_id=f"{h}:log{int(lg['logIndex'], 16)}", block_timestamp=ts,
                          block_number=number, block_hash=bhash,
                          from_address="0x" + topics[1][-40:].lower(),
                          to_address="0x" + topics[2][-40:].lower(),
                          asset=addr, asset_symbol=sym, amount=raw / 10 ** dec,
                          source_table="live_logs"))
    return edges


class Listener:
    def __init__(self, ws_url: str, http_url: str, bootstrap: str, topic: str, reorg_depth: int,
                 max_blocks: int | None, run_minutes: float | None, health_every: int,
                 metrics_file: str | None):
        import requests
        from confluent_kafka import Producer

        self.ws_url, self.http_url, self.topic = ws_url, http_url, topic
        self.session = requests.Session()
        self.producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True,
                                  "linger.ms": 20, "compression.type": "lz4"})
        self.recent: "collections.OrderedDict[int, tuple[str, int]]" = collections.OrderedDict()
        self.reorg_depth = reorg_depth
        self.max_blocks = max_blocks
        self.deadline = time.time() + run_minutes * 60 if run_minutes else None
        self.health_every = health_every
        self.metrics_file = Path(metrics_file) if metrics_file else None
        if self.metrics_file:
            self.metrics_file.parent.mkdir(parents=True, exist_ok=True)
        self.t_start = time.time()
        # cumulative counters
        self.c = collections.Counter()
        # window samples for the health log
        self.win = collections.defaultdict(list)
        self.win_t0 = time.time()

    # ---------- RPC ----------
    def rpc(self, method: str, params: list, retries: int = 3):
        for attempt in range(retries):
            try:
                r = self.session.post(self.http_url, json={"jsonrpc": "2.0", "id": 1, "method": method,
                                                           "params": params}, timeout=20)
                r.raise_for_status()
                body = r.json()
                if "error" in body:
                    raise RuntimeError(f"{method} error: {body['error']}")
                return body["result"]
            except Exception as exc:  # noqa: BLE001
                self.c["rpc_errors"] += 1
                if attempt == retries - 1:
                    raise
                log.warning("rpc %s failed (%r), retry %d", method, exc, attempt + 1)
                time.sleep(1.5 * (attempt + 1))

    def on_delivery(self, err, _msg):
        if err is not None:
            self.c["kafka_errors"] += 1
            if self.c["kafka_errors"] <= 5:
                log.error("kafka delivery error: %s", err)

    # ---------- per block ----------
    def fetch_and_publish(self, block: dict, why: str) -> None:
        """Turn one fetched block into edges and publish them."""
        t0 = time.time()
        bhash = block["hash"].lower()
        logs = self.rpc("eth_getLogs", [{"blockHash": bhash, "address": list(TOKENS),
                                         "topics": [TRANSFER_TOPIC]}])
        eth_edges = block_to_edges(block)
        tok_edges = logs_to_edges(logs or [], block)
        for e in eth_edges + tok_edges:
            self.producer.produce(self.topic, key=e["tx_hash"].encode(), value=edge_to_json(e),
                                  on_delivery=self.on_delivery)
        self.producer.poll(0)
        number = int(block["number"], 16)
        n = len(eth_edges) + len(tok_edges)
        self.recent[number] = (bhash, n)
        self.recent.move_to_end(number)
        while len(self.recent) > self.reorg_depth:
            self.recent.popitem(last=False)
        lag = time.time() - int(block["timestamp"], 16)
        self.c["blocks"] += 1
        self.c["eth_edges"] += len(eth_edges)
        self.c["token_edges"] += len(tok_edges)
        self.c[f"blocks_{why}"] += 1
        self.win["lag"].append(lag)
        self.win["fetch"].append(time.time() - t0 + self.win.pop("_blockfetch", [0])[0])
        self.win["edges"].append(n)
        log.info("block %d [%s]: %d txs -> %d ETH + %d token edges (lag %.1fs)", number, why,
                 len(block.get("transactions", [])), len(eth_edges), len(tok_edges), lag)

    def get_block_by_number(self, number: int) -> dict:
        t0 = time.time()
        for attempt in range(4):
            b = self.rpc("eth_getBlockByNumber", [hex(number), True])
            if b:
                break
            self.c["head_not_found"] += 1
            time.sleep(1.0 + attempt)
        else:
            raise RuntimeError(f"block {number} not served after 4 tries")
        self.win["_blockfetch"] = [time.time() - t0]
        return b

    def handle_head(self, head: dict) -> None:
        number = int(head["number"], 16)
        bhash, parent = head["hash"].lower(), head["parentHash"].lower()
        stored = self.recent.get(number)
        if stored and stored[0] == bhash:
            self.c["dup_heads"] += 1
            return
        if stored:  # same height, new hash: replacement block
            self.c["reorgs"] += 1
            log.warning("REORG at height %d: %s -> %s (%d orphaned edges)", number, stored[0], bhash, stored[1])
            self.c["orphaned_edges"] += stored[1]
            for h in [h for h in self.recent if h >= number]:
                del self.recent[h]
        prev = self.recent.get(number - 1)
        if prev is not None and prev[0] != parent:
            # parent mismatch: walk back until the canonical chain matches the buffer
            self.c["reorgs"] += 1
            depth = self.rewind(number - 1)
            log.warning("REORG below height %d, depth %d, canonical blocks republished", number, depth)
        last = max(self.recent) if self.recent else None
        if last is not None and number - last > 1:
            gap = range(last + 1, number)
            if len(gap) > self.reorg_depth:
                log.warning("gap of %d blocks, backfilling the last %d", len(gap), self.reorg_depth)
                gap = range(number - self.reorg_depth, number)
            for h in gap:
                self.fetch_and_publish(self.get_block_by_number(h), "backfill")
        t0 = time.time()
        block = None
        for attempt in range(4):  # load-balanced public nodes may lag the head by a second
            block = self.rpc("eth_getBlockByHash", [bhash, True])
            if block:
                break
            self.c["head_not_found"] += 1
            time.sleep(1.0 + attempt)
        self.win["_blockfetch"] = [time.time() - t0]
        if not block:
            raise RuntimeError(f"block {number} {bhash} not served after 4 tries")
        self.fetch_and_publish(block, "head")
        self.maybe_health()

    def rewind(self, height: int) -> int:
        """Refetch canonical blocks from `height` down until hashes match. Returns depth."""
        depth = 0
        replaced = []
        h = height
        while h in self.recent and depth < self.reorg_depth:
            b = self.get_block_by_number(h)
            if b["hash"].lower() == self.recent[h][0]:
                break
            self.c["orphaned_edges"] += self.recent[h][1]
            replaced.append(b)
            depth += 1
            h -= 1
        for b in reversed(replaced):
            self.fetch_and_publish(b, "reorg")
        return depth

    # ---------- health ----------
    def health_snapshot(self) -> dict:
        el = max(time.time() - self.win_t0, 1e-6)
        lag, fetch, edges = self.win.get("lag", []), self.win.get("fetch", []), self.win.get("edges", [])
        return {
            "utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            "uptime_min": round((time.time() - self.t_start) / 60, 2),
            "window_s": round(el, 1),
            "blocks_per_min": round(len(lag) / el * 60, 2),
            "edges_per_min": round(sum(edges) / el * 60, 1),
            "lag_mean_s": round(statistics.mean(lag), 2) if lag else None,
            "lag_max_s": round(max(lag), 2) if lag else None,
            "fetch_mean_s": round(statistics.mean(fetch), 3) if fetch else None,
            **{k: self.c[k] for k in ("blocks", "eth_edges", "token_edges", "reorgs", "orphaned_edges",
                                      "blocks_backfill", "blocks_reorg", "dup_heads", "rpc_errors",
                                      "kafka_errors", "ws_reconnects", "head_not_found")},
        }

    def maybe_health(self, force: bool = False) -> None:
        if not force and time.time() - self.win_t0 < self.health_every:
            return
        snap = self.health_snapshot()
        log.info("HEALTH %s", json.dumps(snap))
        if self.metrics_file:
            with self.metrics_file.open("a") as f:
                f.write(json.dumps(snap) + "\n")
        self.win = collections.defaultdict(list)
        self.win_t0 = time.time()

    def done(self) -> bool:
        return bool((self.max_blocks and self.c["blocks_head"] >= self.max_blocks)
                    or (self.deadline and time.time() >= self.deadline))

    # ---------- main loop ----------
    async def run(self) -> None:
        import websockets

        backoff = 1
        while not self.done():
            try:
                async with websockets.connect(self.ws_url, ping_interval=20, max_size=2**22,
                                              open_timeout=20) as ws:
                    await ws.send(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_subscribe",
                                              "params": ["newHeads"]}))
                    ack = json.loads(await ws.recv())
                    if "error" in ack:
                        raise RuntimeError(f"subscribe failed: {ack['error']}")
                    log.info("subscribed to newHeads (sub id %s)", ack.get("result"))
                    backoff = 1
                    while not self.done():
                        timeout = 120 if not self.deadline else max(1, min(120, self.deadline - time.time()))
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=timeout)
                        except asyncio.TimeoutError:
                            if self.done():
                                break
                            raise RuntimeError("no newHeads for 120 s")
                        head = json.loads(raw).get("params", {}).get("result")
                        if not head:
                            continue
                        try:
                            await asyncio.to_thread(self.handle_head, head)
                        except Exception as exc:  # noqa: BLE001  one bad block must not kill the WS
                            log.error("block %s failed: %r (it is backfilled with the next head)",
                                      head.get("number"), exc)
            except Exception as exc:  # noqa: BLE001  (network/RPC errors -> reconnect)
                self.c["ws_reconnects"] += 1
                log.error("websocket error: %r; reconnecting in %ds", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)
            finally:
                self.producer.flush(10)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", DEFAULT_BOOTSTRAP))
    ap.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", TOPIC))
    ap.add_argument("--reorg-depth", type=int, default=64, help="number of recent block hashes kept")
    ap.add_argument("--max-blocks", type=int, default=None, help="stop after N new heads (testing)")
    ap.add_argument("--run-minutes", type=float, default=None, help="stop after N minutes (testing)")
    ap.add_argument("--health-every", type=int, default=60, help="seconds between HEALTH log lines")
    ap.add_argument("--metrics-file", default=os.getenv("LISTENER_METRICS_FILE"),
                    help="append HEALTH snapshots as JSON lines")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    ws_url, http_url = os.getenv("ETH_WS_URL"), os.getenv("ETH_HTTP_URL")
    missing = [n for n, v in (("ETH_WS_URL", ws_url), ("ETH_HTTP_URL", http_url)) if not v]
    if missing:
        sys.exit(
            f"ERROR: missing environment variable(s): {', '.join(missing)}.\n"
            "Set them to an Ethereum node provider endpoint, e.g.\n"
            "  ETH_WS_URL=wss://eth-mainnet.g.alchemy.com/v2/<KEY>\n"
            "  ETH_HTTP_URL=https://eth-mainnet.g.alchemy.com/v2/<KEY>\n"
            "or the keyless public node wss://ethereum-rpc.publicnode.com / https://ethereum-rpc.publicnode.com"
        )
    listener = Listener(ws_url, http_url, args.bootstrap, args.topic, args.reorg_depth, args.max_blocks,
                        args.run_minutes, args.health_every, args.metrics_file)
    try:
        asyncio.run(listener.run())
    except KeyboardInterrupt:
        pass
    listener.maybe_health(force=True)
    s = listener.c
    log.info("stopped: %d blocks (%d head, %d backfill, %d reorg), %d ETH + %d token edges, %d reorgs, "
             "%d RPC errors, %d Kafka errors", s["blocks"], s["blocks_head"], s["blocks_backfill"],
             s["blocks_reorg"], s["eth_edges"], s["token_edges"], s["reorgs"], s["rpc_errors"],
             s["kafka_errors"])


if __name__ == "__main__":
    main()
