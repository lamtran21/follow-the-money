"""Q3. Time-respecting hop expansion in Spark SQL (ask-it-twice, method 3).

Question: how many distinct non-seed wallets sit within 2 hops of the Bybit seeds, Feb 21 - Mar 10 2025,
          time-respecting, with hubs (> 500 distinct receivers) and contracts kept terminal?
Store:    Spark SQL on Dataproc over gs://ftm-aml-2ca76245/silver/transfers (bronze re-extracted from
          BigQuery in December), bronze/contracts and silver/labels.
Method:   staged SQL joins written independently of src/gold/gold_hops.py (DataFrame frontier loop):
          hop1 = edges out of seeds; hop1 nodes = receivers that are not seeds with their first inflow;
          hop2 = edges out of hop-1 nodes after that inflow, dropping senders that are hubs or contracts.
          Edge set = the November definition (dust kept, zero address dropped); blocked set = the
          November seeds.csv addresses (silver/labels.nov_seed).
Check:    must equal 7,161 (2,372 at hop 1 / 4,789 at hop 2), F10 (BigQuery staged SQL and DuckDB
          recursive walk). Also compared with gold_hops --run ask_twice.
Cost:     Dataproc runtime in docs/results/w1_batch.md; result in queries/results/Q3.csv.
usage:    spark-submit q3_hop_expansion.py --base gs://ftm-aml-2ca76245 [--hops 3]
"""
import argparse
import sys
import time

sys.path.insert(0, ".")
from sparkjob import Metrics, spark  # noqa: E402

START, END, HUB = "2025-02-21 00:00:00", "2025-03-11 00:00:00", 500
BYBIT = "bybit_2025_02_21"

STAGES = [
    ("edges", f"""
        SELECT `from` AS src, `to` AS dst, ts FROM silver_transfers
        WHERE ts >= TIMESTAMP '{START}' AND ts < TIMESTAMP '{END}'
          AND block_date BETWEEN DATE '2025-02-21' AND DATE '2025-03-10'"""),
    ("seeds_all", "SELECT DISTINCT address FROM silver_labels WHERE nov_seed"),
    ("seeds_bybit", f"SELECT DISTINCT address FROM silver_labels WHERE nov_seed AND incident_id = '{BYBIT}'"),
    ("hop1", """
        SELECT e.* FROM edges e JOIN seeds_bybit s ON e.src = s.address
        WHERE e.dst != '0x0000000000000000000000000000000000000000'"""),
    ("hop1_nodes", """
        SELECT dst AS address, MIN(ts) AS first_tainted_ts FROM hop1
        WHERE dst NOT IN (SELECT address FROM seeds_all) GROUP BY dst"""),
    ("cand2", "SELECT e.*, n.first_tainted_ts FROM edges e JOIN hop1_nodes n ON e.src = n.address"),
    ("deg2", "SELECT src, COUNT(DISTINCT dst) AS n_recv FROM cand2 GROUP BY src"),
    ("hop2", f"""
        SELECT c.* FROM cand2 c JOIN deg2 d ON c.src = d.src
        LEFT JOIN contracts k ON c.src = k.address
        WHERE d.n_recv <= {HUB} AND k.address IS NULL AND c.ts >= c.first_tainted_ts
          AND c.dst != '0x0000000000000000000000000000000000000000'"""),
    ("lvl2", """
        SELECT address, MIN(hop) AS hop FROM (
          SELECT dst AS address, 1 AS hop FROM hop1 UNION ALL SELECT dst, 2 FROM hop2)
        WHERE address NOT IN (SELECT address FROM seeds_bybit) GROUP BY address"""),
]
HOP3 = [
    ("hop2_nodes", """
        SELECT dst AS address, MIN(ts) AS first_tainted_ts FROM hop2
        WHERE dst NOT IN (SELECT address FROM seeds_all) GROUP BY dst"""),
    ("cand3", "SELECT e.*, n.first_tainted_ts FROM edges e JOIN hop2_nodes n ON e.src = n.address"),
    ("deg3", "SELECT src, COUNT(DISTINCT dst) AS n_recv FROM cand3 GROUP BY src"),
    ("hop3", f"""
        SELECT c.* FROM cand3 c JOIN deg3 d ON c.src = d.src LEFT JOIN contracts k ON c.src = k.address
        WHERE d.n_recv <= {HUB} AND k.address IS NULL AND c.ts >= c.first_tainted_ts
          AND c.dst != '0x0000000000000000000000000000000000000000'"""),
    ("lvl3", """
        SELECT address, MIN(hop) AS hop FROM (
          SELECT dst AS address, 1 AS hop FROM hop1 UNION ALL SELECT dst, 2 FROM hop2 UNION ALL SELECT dst, 3 FROM hop3)
        WHERE address NOT IN (SELECT address FROM seeds_bybit) GROUP BY address"""),
]
COUNT = """SELECT COUNT(*) AS wallets, SUM(CASE WHEN hop = 1 THEN 1 ELSE 0 END) AS at_hop1,
                  SUM(CASE WHEN hop = 2 THEN 1 ELSE 0 END) AS at_hop2,
                  SUM(CASE WHEN hop = 3 THEN 1 ELSE 0 END) AS at_hop3 FROM {lvl}"""

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    ap.add_argument("--hops", type=int, default=2)
    a = ap.parse_args()
    sp = spark("q3_hop_expansion")
    m = Metrics(sp, "q3_hop_expansion", a.base, f"h{a.hops}")
    sp.read.parquet(f"{a.base}/silver/transfers").createOrReplaceTempView("silver_transfers")
    sp.read.parquet(f"{a.base}/silver/labels").createOrReplaceTempView("silver_labels")
    sp.read.parquet(f"{a.base}/bronze/contracts/").select("address").createOrReplaceTempView("contracts")
    t0 = time.time()
    for name, sql in STAGES + (HOP3 if a.hops >= 3 else []):
        sp.sql(sql).createOrReplaceTempView(name)
    sp.table("edges").cache()
    m["input_rows"] = sp.table("edges").count()
    res = sp.sql(COUNT.format(lvl="lvl3" if a.hops >= 3 else "lvl2"))
    r = res.first().asDict()
    m["result"] = r
    m["query_s"] = round(time.time() - t0, 1)
    res.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{a.base}/gold/q3_result_h{a.hops}")
    m.write()
