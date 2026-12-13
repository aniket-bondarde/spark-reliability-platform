import os
import subprocess
import sys
import time
from datetime import datetime

import pyarrow.parquet as pq

from db import log_run

DATASETS = [
    "tx_1m_skew0.parquet",
    "tx_2m_skew0.parquet",
    "tx_4m_skew0.parquet",
    "tx_2m_skew1.parquet",
    "tx_2m_skew15.parquet",
    "tx_4m_skew1.parquet",
]
MEMORIES = ["512m", "768m", "1g", "2g"]
TIMEOUT_SEC = 300


def to_mb(value):
    value = value.lower()
    return int(value[:-1]) * 1024 if value.endswith("g") else int(value[:-1])


total = len(DATASETS) * len(MEMORIES)
n = 0

for name in DATASETS:
    path = f"data/{name}"
    rows = pq.ParquetFile(path).metadata.num_rows
    size_mb = os.path.getsize(path) / (1024 * 1024)

    for mem in MEMORIES:
        n += 1
        print(f"[{n}/{total}] {name} memory={mem} ...", flush=True)
        started = datetime.now()
        t0 = time.time()

        try:
            result = subprocess.run(
                [sys.executable, "src/aml_job.py", "--input", path, "--memory", mem],
                capture_output=True, text=True, timeout=TIMEOUT_SEC,
            )
            if result.returncode != 0:
                log_run("aml_job", started, rows, to_mb(mem), "FAILED",
                        duration_sec=time.time() - t0,
                        error="CRASH: " + result.stderr[-300:], input_mb=size_mb)
                print("    -> FAILED (process crashed)")
            else:
                lines = [l for l in result.stdout.splitlines()
                         if l.startswith(("SUCCESS", "FAILED"))]
                print("    ->", lines[-1] if lines else "finished")

        except subprocess.TimeoutExpired:
            log_run("aml_job", started, rows, to_mb(mem), "FAILED",
                    duration_sec=time.time() - t0,
                    error=f"TIMEOUT after {TIMEOUT_SEC}s", input_mb=size_mb)
            print("    -> FAILED (timeout)")

print("All experiments finished.")
