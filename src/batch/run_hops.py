"""Run the hop expansion in BigQuery (dry-run first, capped bytes).

usage: python src/batch/run_hops.py hop1|hop2 [--dry]
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from common import gcp  # noqa: E402

START, END = "2025-02-21", "2025-03-11"   # Bybit window, end exclusive
HUB_DEG = 500
SQL = ROOT / "src" / "batch" / "sql"


def render(name: str) -> list[str]:
    edges = (SQL / "common_edges.sql").read_text()
    edges = "\n".join(l for l in edges.splitlines() if not l.strip().startswith("--"))
    txt = (SQL / f"{name}.sql").read_text()
    txt = "\n".join(l for l in txt.splitlines() if not l.strip().startswith("--"))
    txt = txt.replace("{EDGES}", edges)
    for k, v in {"{PROJECT}": gcp.GCP_PROJECT, "{START}": START, "{END}": END, "{HUB_DEG}": str(HUB_DEG)}.items():
        txt = txt.replace(k, v)
    return [s.strip() for s in txt.split(";") if s.strip()]


if __name__ == "__main__":
    name, dry = sys.argv[1], "--dry" in sys.argv
    for i, stmt in enumerate(render(name)):
        label = f"{name}.{i}"
        if dry:
            try:
                print(f"{label}: dry-run {gcp.dry_run_gb(stmt):.2f} GB")
            except Exception as e:  # later statements may depend on tables not yet built
                print(f"{label}: dry-run failed ({str(e)[:120]})")
        else:
            gcp.run(stmt, max_gb=45, label=label, to_df=False)
