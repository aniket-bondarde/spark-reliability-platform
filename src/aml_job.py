import argparse
import os
import time
from datetime import datetime

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from db import log_run

parser = argparse.ArgumentParser()
parser.add_argument("--input", default="data/transactions.parquet")
parser.add_argument("--memory", default="1g")
parser.add_argument("--output", default=None,
                    help="folder to save flagged accounts (optional)")
parser.add_argument("--heavy", action="store_true",
                    help="30-day rolling window check per account")
parser.add_argument("--window-days", type=int, default=1)
args = parser.parse_args()

JOB_NAME = "aml_job_heavy" if args.heavy else "aml_job"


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
        .appName(JOB_NAME)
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

    if args.heavy:
        w = (
            Window.partitionBy("account_id")
            .orderBy(F.col("txn_time").cast("timestamp").cast("long"))
            .rangeBetween(-args.window_days * 86400, 0)
        )
        rolling = df.withColumn("rolling_30d", F.sum("amount").over(w))
        suspicious = (
            rolling.filter(F.col("rolling_30d") > 100000)
            .select("account_id")
            .distinct()
        )
    else:
        suspicious = summary.filter(
            (F.col("txn_count") > 120) | (F.col("total_amount") > 1_000_000)
        )

    flagged = suspicious.count()

    if args.output:
        suspicious.write.mode("overwrite").parquet(args.output)
        print(f"Saved flagged accounts to {args.output}")

    duration = time.time() - start
    log_run(JOB_NAME, started_at, rows, to_mb(args.memory), "SUCCESS",
            duration_sec=duration, flagged=flagged,
            top_share=top_share, input_mb=input_mb,
            window_days=(args.window_days if args.heavy else None))
    print(f"SUCCESS rows={rows:,} flagged={flagged:,} "
          f"top_share={top_share:.4%} duration={duration:.1f}s")

except Exception as e:
    duration = time.time() - start
    log_run(JOB_NAME, started_at, rows, to_mb(args.memory), "FAILED",
            duration_sec=duration, error=str(e)[:500],
            top_share=top_share, input_mb=input_mb,
            window_days=(args.window_days if args.heavy else None))
    print("FAILED:", str(e)[:200])

finally:
    if spark is not None:
        spark.stop()