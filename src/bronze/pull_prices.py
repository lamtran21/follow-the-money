"""Pull daily USD prices for the assets the pipeline converts to ETH-eq / USD.

Source: Binance public market data API (no key), ETHUSDT 1d klines,
  https://data-api.binance.vision/api/v3/klines
  Docs: https://developers.binance.com/docs/binance-spot-api-docs/rest-api/market-data-endpoints
  Terms: Binance public market data, free to query without an account; use is
  subject to the Binance Terms of Use (https://www.binance.com/en/terms).
  data-api.binance.vision serves market data only.

Price = daily close (00:00-23:59:59 UTC candle) of ETHUSDT, in USDT, treated as USD.
Assumptions (stated in docs/results/w2_labels.md):
  ETH, WETH, stETH = ETHUSDT close (stETH traded near 1:1 with ETH in the window)
  USDT, USDC, DAI  = 1.0

Windows: 2025-01-01 .. 2025-04-01 (inclusive) and the last 30 days before the run date.
Output: data/labels/prices_daily.csv (date, symbol, usd)
"""
from __future__ import annotations

import datetime as dt
import json
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "data" / "labels" / "prices_daily.csv"
URL = "https://data-api.binance.vision/api/v3/klines?symbol=ETHUSDT&interval=1d&startTime={s}&endTime={e}&limit=1000"
ETH_LIKE = ["ETH", "WETH", "stETH"]
STABLES = ["USDT", "USDC", "DAI"]


def klines(start: dt.date, end: dt.date) -> dict[str, float]:
    s = int(dt.datetime(start.year, start.month, start.day, tzinfo=dt.timezone.utc).timestamp() * 1000)
    e = int(dt.datetime(end.year, end.month, end.day, 23, 59, 59, tzinfo=dt.timezone.utc).timestamp() * 1000)
    with urllib.request.urlopen(URL.format(s=s, e=e), timeout=30) as r:
        rows = json.load(r)
    return {dt.datetime.fromtimestamp(k[0] / 1000, dt.timezone.utc).date().isoformat(): float(k[4]) for k in rows}


def main() -> None:
    today = dt.datetime.now(dt.timezone.utc).date()
    eth = klines(dt.date(2025, 1, 1), dt.date(2025, 4, 1))
    eth.update(klines(today - dt.timedelta(days=30), today))
    OUT.parent.mkdir(parents=True, exist_ok=True)
    lines = ["date,symbol,usd"]
    for d in sorted(eth):
        lines += [f"{d},{sym},{eth[d]}" for sym in ETH_LIKE]
        lines += [f"{d},{sym},1.0" for sym in STABLES]
    OUT.write_text("\n".join(lines) + "\n")
    print(f"days {len(eth)} ({min(eth)}..{max(eth)}), rows {len(lines) - 1} -> {OUT}")
    for d in ("2025-01-23", "2025-02-21", "2025-02-24"):
        print(d, eth.get(d))


if __name__ == "__main__":
    main()
