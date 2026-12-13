import os
import signal
import subprocess
import sys
import time
from datetime import datetime

import pandas as pd
import psycopg
import pyarrow.parquet as pq
from dotenv import load_dotenv

from db import log_run

load_dotenv()

DATASETS = [
    "tx_1m_skew0.parquet",
    "tx_2m_skew0.parquet",
    "tx_4m_skew0.parquet",
    "tx_2m_skew1.parquet",
    "tx_2m_skew15.parquet",
    "tx_4m_skew1.parquet",
    "tx_2m_skew12.parquet",
    "tx_2m_skew135.parquet",
    "tx_3m_skew12.parquet",
]
WINDOWS = [1, 2]
MEMORIES = ["512m", "1g", "2g"]
TIMEOUT_SEC = 180
JOB_NAME = "aml_job_heavy"


def to_mb(value):
    value = value.lower()
    return int(value[:-1]) * 1024 if value.endswith("g") else int(value[:-1])


def connect():
    return psycopg.connect(
        host="localhost",
        port=5432,
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def already_done(rows, top_share, mem_mb, window):
    with connect() as conn:
        row = conn.execute(
            """
            SELECT COUNT(*) FROM job_runs
            WHERE job_name = %s AND input_rows = %s
              AND ABS(top_account_share - %s) < 0.00001
              AND executor_memory_mb = %s AND window_days = %s
            """,
            (JOB_NAME, rows, top_share, mem_mb, window),
        ).fetchone()
    return row[0] > 0


def dataset_stats(path):
    rows = pq.ParquetFile(path).metadata.num_rows
    size_mb = os.path.getsize(path) / (1024 * 1024)
    accounts = pd.read_parquet(path, columns=["account_id"])["account_id"]
    top_share = float(accounts.value_counts().iloc[0]) / rows
    return rows, size_mb, top_share


def kill_group(proc):
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    subprocess.run(["pkill", "-9", "-f", "SparkSubmit"], check=False)


total = len(DATASETS) * len(WINDOWS) * len(MEMORIES)
n = 0
proc = None

try:
    for name in DATASETS:
        path = f"data/{name}"
        rows, size_mb, top_share = dataset_stats(path)

        for window in WINDOWS:
            for mem in MEMORIES:
                n += 1
                label = f"[{n}/{total}] {name} window={window}d memory={mem}"

                if already_done(rows, top_share, to_mb(mem), window):
                    print(label, "-> skipped (already in table)", flush=True)
                    continue

                print(label, "...", flush=True)
                started = datetime.now()
                t0 = time.time()

                proc = subprocess.Popen(
                    [sys.executable, "src/aml_job.py", "--heavy",
                     "--window-days", str(window),
                     "--input", path, "--memory", mem],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                    start_new_session=True,
                )

                try:
                    _, err = proc.communicate(timeout=TIMEOUT_SEC)
                    secs = time.time() - t0
                    if proc.returncode != 0:
                        log_run(JOB_NAME, started, rows, to_mb(mem), "FAILED",
                                duration_sec=secs,
                                error="CRASH: " + (err or "")[-300:],
                                top_share=top_share, input_mb=size_mb,
                                window_days=window)
                        print(f"    -> FAILED (crash, exit {proc.returncode}) "
                              f"after {secs:.0f}s", flush=True)
                    else:
                        print(f"    -> finished in {secs:.0f}s "
                              f"(status saved by the job)", flush=True)

                except subprocess.TimeoutExpired:
                    kill_group(proc)
                    proc.communicate()
                    log_run(JOB_NAME, started, rows, to_mb(mem), "FAILED",
                            duration_sec=float(TIMEOUT_SEC),
                            error=f"TIMEOUT after {TIMEOUT_SEC}s",
                            top_share=top_share, input_mb=size_mb,
                            window_days=window)
                    print(f"    -> FAILED (timeout after {TIMEOUT_SEC}s)",
                          flush=True)

except KeyboardInterrupt:
    if proc is not None:
        kill_group(proc)
    print("\nStopped by you. Run the same command again to resume.")
    sys.exit(1)

print("All experiments finished.")
