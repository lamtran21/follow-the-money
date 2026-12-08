"""Shared helpers for the W1 Spark jobs (silver and gold). Shipped to Dataproc with --py-files.

- spark(): one SparkSession, UTC session time zone.
- Metrics: wall time, input rows, output rows and Spark stage totals (tasks, shuffle read/write bytes,
  input bytes) read from the driver's own REST API. Written as one JSON file per job run to
  <base>/gold/metrics/ and printed with the prefix [metrics].
"""
from __future__ import annotations

import json
import time
import urllib.request

from pyspark.sql import SparkSession

ZERO = "0x0000000000000000000000000000000000000000"


def spark(name: str) -> SparkSession:
    s = (SparkSession.builder.appName(name)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .config("spark.sql.adaptive.enabled", "true")
         .getOrCreate())
    s.sparkContext.setLogLevel("WARN")
    return s


def _stage_totals(sp: SparkSession) -> dict:
    sc = sp.sparkContext
    try:
        url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages?status=complete"
        stages = json.load(urllib.request.urlopen(url, timeout=10))
    except Exception as e:  # UI disabled or unreachable: report what we can
        return {"stage_metrics_error": str(e)[:200]}
    tot = {"stages": len(stages), "tasks": 0, "input_bytes": 0, "shuffle_read_bytes": 0,
           "shuffle_write_bytes": 0, "executor_run_ms": 0}
    for st in stages:
        tot["tasks"] += st.get("numCompleteTasks", 0)
        tot["input_bytes"] += st.get("inputBytes", 0)
        tot["shuffle_read_bytes"] += st.get("shuffleReadBytes", 0)
        tot["shuffle_write_bytes"] += st.get("shuffleWriteBytes", 0)
        tot["executor_run_ms"] += st.get("executorRunTime", 0)
    return tot


class Metrics:
    def __init__(self, sp: SparkSession, job: str, base: str, tag: str = ""):
        self.sp, self.job, self.base, self.tag = sp, job, base, tag
        self.t0 = time.time()
        self.m: dict = {"job": job, "tag": tag}

    def __setitem__(self, k, v):
        self.m[k] = v
        print(f"[metrics] {self.job}{'/' + self.tag if self.tag else ''} {k} = {v}", flush=True)

    def write(self) -> dict:
        self.m["wall_s"] = round(time.time() - self.t0, 1)
        self.m.update(_stage_totals(self.sp))
        self.m["executors"] = self.sp.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1
        self.m["default_parallelism"] = self.sp.sparkContext.defaultParallelism
        name = f"{self.job}{'_' + self.tag if self.tag else ''}"
        txt = json.dumps(self.m)
        print(f"[metrics] FINAL {txt}", flush=True)
        self.sp.createDataFrame([(txt,)], "value string").coalesce(1).write.mode("overwrite").text(
            f"{self.base}/gold/metrics/{name}")
        return self.m
