"""Bronze export: BigQuery crypto_ethereum -> GCS Parquet, one job pair per month.

usage:
  python src/bronze/export_bigquery.py --dry            # dry-run every query, print GB
  python src/bronze/export_bigquery.py [2025-01 ...]    # run (default: all three months + contracts)
  python src/bronze/export_bigquery.py contracts

Per month: (1) query job running the SELECT in queries/q1_bronze_export.sql into the staging table
`aml.bronze_edges_<yyyy_mm>` (dry-run first, maximum_bytes_billed = 100 GB, logged in
data/bq_cost_log.csv); (2) free extract job to gs://<bucket>/bronze/eth_value_edges/month=<yyyy-mm>/.
EXPORT DATA straight over the public views fails the byte cap: BigQuery checks it against the
unpruned 5.4 TB view size (see the Q1 header). Staging tables expire after 3 days.
Row and file counts go to data/bronze_export_stats.csv.
"""
from __future__ import annotations

import csv
import datetime as dt
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from common import gcp  # noqa: E402
from google.cloud import bigquery  # noqa: E402

BUCKET = os.environ["GCS_BUCKET"]  # from .env, loaded by common.gcp
MAX_GB = 100
MONTHS = {"2025-01": ("2025-01-01", "2025-02-01"),
          "2025-02": ("2025-02-01", "2025-03-01"),
          "2025-03": ("2025-03-01", "2025-04-01")}
STATS = ROOT / "data" / "bronze_export_stats.csv"

CONTRACTS_SQL = """
SELECT address, MIN(block_timestamp) AS created_ts, LOGICAL_OR(is_erc20) AS is_erc20
FROM `bigquery-public-data.crypto_ethereum.contracts`
GROUP BY address
"""


def month_sql(month: str) -> str:
    start, end = MONTHS[month]
    txt = (ROOT / "queries" / "q1_bronze_export.sql").read_text()
    txt = txt.split("-- Contracts (one job")[0]
    txt = "\n".join(l for l in txt.splitlines() if not l.strip().startswith("--"))
    return txt.replace("{START}", start).replace("{END}", end).strip().rstrip(";")


def run_export(label: str, sql: str, table: str, uri: str, dry: bool) -> None:
    est = gcp.dry_run_gb(sql)
    print(f"[bq] {label}: dry-run {est:.2f} GB (cap {MAX_GB} GB)", flush=True)
    if dry:
        return
    if est > MAX_GB:
        raise RuntimeError(f"{label}: estimate {est:.1f} GB exceeds cap")
    c = gcp.client()
    dest = f"{gcp.GCP_PROJECT}.{gcp.DATASET}.{table}"
    cfg = bigquery.QueryJobConfig(maximum_bytes_billed=int(MAX_GB * 1e9), destination=dest,
                                  write_disposition="WRITE_TRUNCATE")
    t0 = time.time()
    job = c.query(sql, job_config=cfg)
    job.result()
    q_secs = time.time() - t0
    billed = (job.total_bytes_billed or 0) / 1e9
    gcp.log_cost(label, est, billed)
    t = c.get_table(dest)
    t.expires = dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=3)
    c.update_table(t, ["expires"])
    print(f"[bq] {label}: billed {billed:.2f} GB in {q_secs:.0f}s, rows={t.num_rows:,} "
          f"table={t.num_bytes/1e9:.2f} GB", flush=True)
    t1 = time.time()
    ecfg = bigquery.ExtractJobConfig(destination_format="PARQUET", compression="SNAPPY")
    ej = c.extract_table(dest, uri, job_config=ecfg, location=gcp.LOCATION)
    ej.result()
    e_secs = time.time() - t1
    files = sum(ej.destination_uri_file_counts or [])
    print(f"[bq] {label}: extract to {uri} in {e_secs:.0f}s, files={files}", flush=True)
    new = not STATS.exists()
    with STATS.open("a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["utc", "label", "query_job", "extract_job", "estimate_gb", "billed_gb",
                        "query_s", "extract_s", "rows", "table_gb", "files", "uri"])
        w.writerow([dt.datetime.utcnow().isoformat(timespec="seconds"), label, job.job_id, ej.job_id,
                    f"{est:.3f}", f"{billed:.3f}", f"{q_secs:.0f}", f"{e_secs:.0f}", t.num_rows,
                    f"{t.num_bytes/1e9:.3f}", files, uri])


if __name__ == "__main__":
    dry = "--dry" in sys.argv
    targets = [a for a in sys.argv[1:] if not a.startswith("--")] or [*MONTHS, "contracts"]
    for t in targets:
        if t == "contracts":
            run_export("w1_bronze_contracts", CONTRACTS_SQL, "bronze_contracts",
                       f"gs://{BUCKET}/bronze/contracts/part-*.parquet", dry)
        else:
            run_export(f"w1_bronze_edges_{t}", month_sql(t), f"bronze_edges_{t.replace('-', '_')}",
                       f"gs://{BUCKET}/bronze/eth_value_edges/month={t}/part-*.parquet", dry)
