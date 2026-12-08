"""Run a pipeline script against the cloud stores.

Reads .env, maps the cloud keys onto the names the scripts read, and runs the command.
Local test values stay in .env untouched. No value is printed.

  python infra/with_cloud_env.py python src/graph/load_neo4j.py
"""
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MAP = {
    "NEO4J_URI": "AURA_NEO4J_URI",
    "NEO4J_USER": "AURA_NEO4J_USER",
    "NEO4J_PASSWORD": "AURA_NEO4J_PASSWORD",
    "MONGODB_URI_WRITER": "ATLAS_URI_WRITER",
    "MONGODB_URI_READER": "ATLAS_URI_READER",
    "MONGODB_URI": "ATLAS_URI_WRITER",
}

vals = {}
for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1)
        vals[k.strip()] = v.strip().strip('"').strip("'")

env = dict(os.environ)
env.update({k: v for k, v in vals.items() if v})
for target, source in MAP.items():
    if vals.get(source):
        env[target] = vals[source]
env["FTM_TARGET"] = "cloud"

sys.exit(subprocess.call(sys.argv[1:], env=env, cwd=ROOT))
