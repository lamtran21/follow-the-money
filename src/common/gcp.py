"""BigQuery helper pinned to the project's Google account.

All Google Cloud calls go through one account, GCP_ACCOUNT in .env.
Application Default Credentials on this machine point to a different account,
so we never use ADC: we mint a short-lived OAuth token from the gcloud CLI for
the pinned account and hand it to the BigQuery client explicitly.

Every query is dry-run first and run with a hard maximum_bytes_billed cap.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import time
from pathlib import Path

from google.cloud import bigquery
from google.oauth2.credentials import Credentials

_ENV = Path(__file__).resolve().parents[2] / ".env"
if _ENV.exists():  # existing environment variables win; values are never printed
    for _line in _ENV.read_text(encoding="utf-8").splitlines():
        _k, _, _v = _line.partition("=")
        if _v.strip() and not _line.lstrip().startswith("#"):
            os.environ.setdefault(_k.strip(), _v.strip().strip('"').strip("'"))

GCP_ACCOUNT = os.environ.get("GCP_ACCOUNT", "")  # set GCP_ACCOUNT and GCP_PROJECT in .env
GCP_PROJECT = os.environ.get("GCP_PROJECT", "")
DATASET = "aml"  # derived tables live in {GCP_PROJECT}.aml (location US)
LOCATION = "US"
DEFAULT_MAX_GB = 40  # hard per-query cap; free tier is 1 TiB / month

_client: bigquery.Client | None = None
_client_born = 0.0


def _token() -> str:
    gcloud = shutil.which("gcloud.cmd") or shutil.which("gcloud")  # .cmd first on Windows
    out = subprocess.run(
        [gcloud, "auth", "print-access-token", f"--account={GCP_ACCOUNT}"],
        capture_output=True, text=True, check=True,
    )
    return out.stdout.strip()


def client() -> bigquery.Client:
    """Return a BigQuery client; re-mint the token every 45 minutes."""
    global _client, _client_born
    if _client is None or time.time() - _client_born > 45 * 60:
        creds = Credentials(token=_token())
        _client = bigquery.Client(project=GCP_PROJECT, credentials=creds, location=LOCATION)
        _client_born = time.time()
    return _client


def dry_run_gb(sql: str) -> float:
    cfg = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
    job = client().query(sql, job_config=cfg)
    return job.total_bytes_processed / 1e9


def run(sql: str, max_gb: float = DEFAULT_MAX_GB, label: str = "", to_df: bool = True):
    """Dry-run, print the estimate, then execute with a byte cap."""
    est = dry_run_gb(sql)
    print(f"[bq] {label or 'query'}: estimate {est:.2f} GB (cap {max_gb} GB)", flush=True)
    if est > max_gb:
        raise RuntimeError(f"{label}: estimate {est:.1f} GB exceeds cap {max_gb} GB")
    cfg = bigquery.QueryJobConfig(maximum_bytes_billed=int(max_gb * 1e9))
    t0 = time.time()
    job = client().query(sql, job_config=cfg)
    res = job.result()
    billed = (job.total_bytes_billed or 0) / 1e9
    print(f"[bq] {label or 'query'}: billed {billed:.2f} GB in {time.time()-t0:.1f}s", flush=True)
    log_cost(label, est, billed)
    return res.to_dataframe() if to_df else res


def log_cost(label: str, est: float, billed: float) -> None:
    import csv, datetime, pathlib
    p = pathlib.Path(__file__).resolve().parents[2] / "data" / "bq_cost_log.csv"
    new = not p.exists()
    with p.open("a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["utc", "label", "estimate_gb", "billed_gb"])
        w.writerow([datetime.datetime.utcnow().isoformat(timespec="seconds"), label, f"{est:.3f}", f"{billed:.3f}"])
