import argparse
import os
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from db import log_run

parser = argparse.ArgumentParser()
parser.add_argument("--input", default="data/transactions.parquet")
parser.add_argument("--memory", default="1g")
parser.add_argument("--output", default=None,
                    help="folder to save flagged accounts (optional)")
args = parser.parse_args()


def to_mb(value):
    value = value.lower()
    return int(value[:-1]) * 1024 if value.endswith("g") else int(value[:-1])


started_at = datetime.now()
start = time.time()
rows = None
top_share = None
spark = None
input_mb = os.path.getsize(args.input) / (1024 * 1024)

try:
    spark = (
        SparkSession.builder
        .appName("aml_job")
        .master("local[2]")
        .config("spark.driver.memory", args.memory)
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    df = spark.read.parquet(args.input)
    rows = df.count()

    summary = df.groupBy("account_id").agg(
        F.count("*").alias("txn_count"),
        F.sum("amount").alias("total_amount"),
    )

    top_share = summary.agg(F.max("txn_count")).first()[0] / rows

    suspicious = summary.filter(
        (F.col("txn_count") > 120) | (F.col("total_amount") > 1_000_000)
    )
    flagged = suspicious.count()

    if args.output:
        suspicious.write.mode("overwrite").parquet(args.output)
        print(f"Saved flagged accounts to {args.output}")

    duration = time.time() - start
    log_run("aml_job", started_at, rows, to_mb(args.memory), "SUCCESS",
            duration_sec=duration, flagged=flagged,
            top_share=top_share, input_mb=input_mb)
    print(f"SUCCESS rows={rows:,} flagged={flagged:,} "
          f"top_share={top_share:.4%} duration={duration:.1f}s")

except Exception as e:
    duration = time.time() - start
    log_run("aml_job", started_at, rows, to_mb(args.memory), "FAILED",
            duration_sec=duration, error=str(e)[:500],
            top_share=top_share, input_mb=input_mb)
    print("FAILED:", str(e)[:200])

finally:
    if spark is not None:
        spark.stop()
