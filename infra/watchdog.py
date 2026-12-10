"""Progress check for the build agents. Prints one status block; flags anything that looks stuck.

  python infra/watchdog.py

Compares against the previous run (infra/.watchdog_state.json, git-ignored) so a lack of change shows up.
Never prints secrets.
"""
import datetime as dt
import json
import os
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / "infra" / ".watchdog_state.json"
PROJECT, REGION = os.environ.get("GCP_PROJECT", ""), os.environ.get("GCP_REGION", "us-central1")
WATCH = ["docs/results", "src/silver", "src/gold", "src/ai", "infra/dataproc", "data/gold", "queries/results"]
now = time.time()


def sh(cmd: str, timeout: int = 60) -> str:
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout).stdout.strip()
    except Exception as e:  # noqa: BLE001
        return f"ERR {type(e).__name__}"


def newest(rel: str):
    best = (0.0, "")
    for p in (ROOT / rel).rglob("*"):
        if p.is_file() and "__pycache__" not in p.parts:
            m = p.stat().st_mtime
            if m > best[0]:
                best = (m, str(p.relative_to(ROOT)))
    return best


prev = json.loads(STATE.read_text()) if STATE.exists() else {}
cur, flags = {}, []

# Dataproc
clusters = sh(f'gcloud dataproc clusters list --region {REGION} --project {PROJECT} '
              f'--format="value(clusterName,status.state)"')
jobs = sh(f'gcloud dataproc jobs list --region {REGION} --project {PROJECT} --limit 6 '
          f'--format="value(reference.jobId,pysparkJob.mainPythonFileUri.basename(),status.state,status.stateStartTime)"')
print("== Dataproc clusters:", clusters or "none")
running = 0
for line in jobs.splitlines():
    parts = line.split("\t")
    if len(parts) < 4:
        continue
    jid, script, state, start = parts[:4]
    age_min = (dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(start.replace("Z", "+00:00"))).total_seconds() / 60
    print(f"   job {jid[:8]} {script:24s} {state:8s} {age_min:6.0f} min in state")
    if state == "RUNNING":
        running += 1
        if age_min > 40:
            flags.append(f"Dataproc job {script} RUNNING {age_min:.0f} min (expected < 20)")
if clusters and running == 0:
    flags.append("Dataproc cluster is up with no running job (idle billing; auto-delete after 30 min idle)")

# Files the agents write
print("== Newest file per area (minutes ago)")
for rel in WATCH:
    m, f = newest(rel)
    cur[f"mtime:{rel}"] = m
    print(f"   {rel:18s} {((now - m) / 60) if m else -1:7.0f}  {f}")
latest = max(v for k, v in cur.items() if k.startswith("mtime:"))
print(f"   newest write anywhere: {(now - latest) / 60:.0f} min ago")

# AI progress: explanations in local Mongo, Ollama activity
try:
    from pymongo import MongoClient
    db = MongoClient("mongodb://localhost:27017/?directConnection=true", serverSelectionTimeoutMS=3000)["aml"]
    n_real = db.explanations.count_documents({"placeholder": {"$ne": True}})
    cur["explanations"] = n_real
    print(f"== Explanations (local Mongo, non-placeholder): {n_real} (was {prev.get('explanations', '?')})")
except Exception as e:  # noqa: BLE001
    print("== Explanations: local Mongo unreachable", type(e).__name__)
ollama = os.path.join(os.environ.get("LOCALAPPDATA", ""), "Programs", "Ollama", "ollama.exe")
print("== Ollama loaded models:", sh(f'"{ollama}" ps').replace("\n", " | ") if os.path.exists(ollama) else "not installed")

# Stuck rule: nothing changed since last check and the last check was >= 9 min ago
if prev:
    gap = (now - prev.get("t", now)) / 60
    changed = any(cur.get(k) != prev.get(k) for k in cur)
    if not changed and gap >= 9 and not running:
        flags.append(f"No file or explanation change in the last {gap:.0f} min and no Dataproc job running")
cur["t"] = now
STATE.write_text(json.dumps(cur))

print("== FLAGS:", "; ".join(flags) if flags else "none")
