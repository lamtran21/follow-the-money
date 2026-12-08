"""Live Ethereum listener: newHeads (WebSocket) -> full block (HTTP) -> Kafka.

    export ETH_WS_URL=wss://eth-mainnet.g.alchemy.com/v2/<KEY>
    export ETH_HTTP_URL=https://eth-mainnet.g.alchemy.com/v2/<KEY>
    python src/streaming/live_listener.py [--bootstrap localhost:19092] [--max-blocks 20]

For each new head the block is fetched with eth_getBlockByNumber(hash, full=true)
and converted to the edge schema:
  * native ETH transfers: top-level txs with value > 0  (asset='ETH')
  * ERC-20 transfer(address,uint256) calls to USDT/USDC decoded from calldata
    (top-level only; internal transfers / transferFrom need logs or traces and
    are left to the batch side).
Message key = tx_hash so downstream upserts are idempotent. A ring buffer of the
last N block hashes detects reorgs (parentHash mismatch / same height, new hash);
reorgs are logged and the replacement block is published (consumers dedupe on
tx_hash). Alchemy usage: newHeads subscription + one getBlock per block.
"""
from __future__ import annotations

import argparse
import asyncio
import collections
import datetime as dt
import json
import logging
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from edge_schema import DEFAULT_BOOTSTRAP, TOPIC, edge_to_json  # noqa: E402

log = logging.getLogger("live_listener")

TOKENS = {  # lowercase contract -> (symbol, decimals)
    "0xdac17f958d2ee523a2206206994597c13d831ec7": ("USDT", 6),
    "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48": ("USDC", 6),
}
TRANSFER_SELECTOR = "0xa9059cbb"


def block_to_edges(block: dict) -> list[dict]:
    ts = dt.datetime.fromtimestamp(int(block["timestamp"], 16), tz=dt.timezone.utc)
    number = int(block["number"], 16)
    edges = []
    for tx in block.get("transactions", []):
        frm = (tx.get("from") or "").lower()
        to = (tx.get("to") or "").lower()
        if not to:  # contract creation
            continue
        value = int(tx.get("value", "0x0"), 16)
        if value > 0:
            edges.append(dict(tx_hash=tx["hash"].lower(), block_timestamp=ts, block_number=number,
                              from_address=frm, to_address=to, asset="ETH", asset_symbol="ETH",
                              amount=value / 1e18, source_table="live_block"))
        inp = tx.get("input") or ""
        if to in TOKENS and inp.startswith(TRANSFER_SELECTOR) and len(inp) >= 10 + 128:
            sym, dec = TOKENS[to]
            recipient = "0x" + inp[10 + 24:10 + 64].lower()
            amt = int(inp[10 + 64:10 + 128], 16) / 10 ** dec
            edges.append(dict(tx_hash=tx["hash"].lower(), block_timestamp=ts, block_number=number,
                              from_address=frm, to_address=recipient, asset=to, asset_symbol=sym,
                              amount=amt, source_table="live_block"))
    return edges


class Listener:
    def __init__(self, ws_url: str, http_url: str, bootstrap: str, topic: str,
                 reorg_depth: int, max_blocks: int | None):
        import requests
        from confluent_kafka import Producer

        self.ws_url, self.http_url, self.topic = ws_url, http_url, topic
        self.session = requests.Session()
        self.producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True,
                                  "linger.ms": 20, "compression.type": "lz4"})
        self.recent: "collections.OrderedDict[int, str]" = collections.OrderedDict()
        self.reorg_depth = reorg_depth
        self.max_blocks = max_blocks
        self.blocks_done = 0
        self.reorgs = 0

    def rpc(self, method: str, params: list):
        r = self.session.post(self.http_url, json={"jsonrpc": "2.0", "id": 1, "method": method,
                                                   "params": params}, timeout=20)
        r.raise_for_status()
        body = r.json()
        if "error" in body:
            raise RuntimeError(f"{method} error: {body['error']}")
        return body["result"]

    def check_reorg(self, number: int, bhash: str, parent: str) -> bool:
        """Return True if this exact block was already processed."""
        if self.recent.get(number) == bhash:
            return True
        if number in self.recent:
            self.reorgs += 1
            log.warning("REORG at height %d: %s -> %s", number, self.recent[number], bhash)
            for h in [h for h in self.recent if h >= number]:
                del self.recent[h]
        prev = self.recent.get(number - 1)
        if prev is not None and prev != parent:
            self.reorgs += 1
            log.warning("REORG: block %d parent %s != stored %s (depth>=1)", number, parent, prev)
        self.recent[number] = bhash
        while len(self.recent) > self.reorg_depth:
            self.recent.popitem(last=False)
        return False

    def handle_head(self, head: dict) -> None:
        number = int(head["number"], 16)
        bhash, parent = head["hash"].lower(), head["parentHash"].lower()
        if self.check_reorg(number, bhash, parent):
            return
        t0 = time.time()
        block = self.rpc("eth_getBlockByHash", [bhash, True]) or \
            self.rpc("eth_getBlockByNumber", [hex(number), True])
        edges = block_to_edges(block)
        for e in edges:
            self.producer.produce(self.topic, key=e["tx_hash"].encode(), value=edge_to_json(e))
        self.producer.poll(0)
        lag = t0 - int(block["timestamp"], 16)
        log.info("block %d: %d txs -> %d edges (head lag %.1fs, fetch %.2fs)",
                 number, len(block.get("transactions", [])), len(edges), lag, time.time() - t0)
        self.blocks_done += 1

    async def run(self) -> None:
        import websockets

        backoff = 1
        while True:
            try:
                async with websockets.connect(self.ws_url, ping_interval=20, max_size=2**22) as ws:
                    await ws.send(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_subscribe",
                                              "params": ["newHeads"]}))
                    ack = json.loads(await ws.recv())
                    if "error" in ack:
                        raise RuntimeError(f"subscribe failed: {ack['error']}")
                    log.info("subscribed to newHeads (sub id %s)", ack.get("result"))
                    backoff = 1
                    async for raw in ws:
                        msg = json.loads(raw)
                        head = msg.get("params", {}).get("result")
                        if not head:
                            continue
                        await asyncio.to_thread(self.handle_head, head)
                        if self.max_blocks and self.blocks_done >= self.max_blocks:
                            return
            except Exception as exc:  # noqa: BLE001  (network/RPC errors -> reconnect)
                log.error("websocket error: %r; reconnecting in %ds", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)
            finally:
                self.producer.flush(10)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", DEFAULT_BOOTSTRAP))
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--reorg-depth", type=int, default=64, help="number of recent block hashes kept")
    ap.add_argument("--max-blocks", type=int, default=None, help="stop after N blocks (demo/testing)")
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
            "No key is bundled; use replay_producer.py for offline testing."
        )
    listener = Listener(ws_url, http_url, args.bootstrap, args.topic, args.reorg_depth, args.max_blocks)
    try:
        asyncio.run(listener.run())
    except KeyboardInterrupt:
        pass
    log.info("stopped: %d blocks, %d reorgs", listener.blocks_done, listener.reorgs)


if __name__ == "__main__":
    main()
