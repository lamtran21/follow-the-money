"""Build the seed label table from the raw label files and load it to BigQuery.

Inputs (data/raw/labels/, downloaded 2026-11-15):
  fbi_psa250226.html        FBI IC3 PSA I-022625-PSA (Bybit / TraderTraitor)
  ofac_eth.txt              OFAC SDN ETH addresses (0xB10C mirror)
  scamsniffer_address.json  ScamSniffer blacklist
Plus one address from public reporting that we verify on-chain before use:
  the Bybit exploiter wallet that received the stolen ETH on 2025-02-21.

Output: data/seeds/seeds.csv and BigQuery table aml.seeds
  grain: one row per (address, source)
"""
from __future__ import annotations

import hashlib
import json
import re
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from common import gcp  # noqa: E402

RAW = ROOT / "data" / "raw" / "labels"
OUT = ROOT / "data" / "seeds" / "seeds.csv"
ADDR = re.compile(r"0x[0-9a-fA-F]{40}")
PULLED = "2026-11-15"

BYBIT_EXPLOITER = "0x47666fab8bd0ac7003bce3f5c3585383f09486e2"


def split_of(addr: str) -> str:
    """Deterministic 80/20 split for later held-out label checks."""
    return "holdout" if int(hashlib.sha1(addr.encode()).hexdigest(), 16) % 5 == 0 else "train"


def main() -> None:
    rows = []
    html = (RAW / "fbi_psa250226.html").read_text(encoding="utf-8", errors="ignore")
    for a in sorted({m.lower() for m in ADDR.findall(html)}):
        rows.append((a, "fbi_ic3_psa250226", "hack_proceeds", "2025-02-26", "Bybit/TraderTraitor (DPRK)"))
    for line in (RAW / "ofac_eth.txt").read_text().splitlines():
        line = line.strip()
        if ADDR.fullmatch(line):
            rows.append((line.lower(), "ofac_sdn", "sanctions", PULLED, "SDN list as of pull date"))
    for a in json.loads((RAW / "scamsniffer_address.json").read_text()):
        if isinstance(a, str) and ADDR.fullmatch(a.strip()):
            rows.append((a.strip().lower(), "scamsniffer", "scam", PULLED, "community phishing list"))
    rows.append((BYBIT_EXPLOITER, "public_reporting_onchain_verified", "hack_proceeds", "2025-02-21",
                 "Bybit exploiter; verified on-chain by src/labels/verify_exploiter.sql"))

    df = pd.DataFrame(rows, columns=["address", "source", "category", "list_date", "note"])
    before = len(df)
    df = df.drop_duplicates(["address", "source"])
    df["split"] = df["address"].map(split_of)
    df["is_bybit_seed"] = df["source"].isin(["fbi_ic3_psa250226", "public_reporting_onchain_verified"])
    OUT.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(OUT, index=False)

    print(f"rows read {before}, after dedupe {len(df)}, distinct addresses {df.address.nunique()}")
    print(df.groupby(["source", "category"]).size().to_string())
    multi = df.groupby("address").source.nunique()
    print(f"addresses on >1 list: {(multi > 1).sum()}")
    if (multi > 1).any():
        print(df[df.address.isin(multi[multi > 1].index)].sort_values("address").to_string(index=False))

    if "--load" in sys.argv:
        from google.cloud import bigquery
        c = gcp.client()
        c.create_dataset(bigquery.Dataset(f"{gcp.GCP_PROJECT}.{gcp.DATASET}"), exists_ok=True)
        job = c.load_table_from_dataframe(
            df, f"{gcp.GCP_PROJECT}.{gcp.DATASET}.seeds",
            job_config=bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE"),
        )
        job.result()
        print(f"loaded {job.output_rows} rows to {gcp.DATASET}.seeds")


if __name__ == "__main__":
    main()
