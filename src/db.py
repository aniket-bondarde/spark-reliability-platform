import os
import psycopg
from dotenv import load_dotenv

load_dotenv()


def log_run(job_name, started_at, input_rows, memory_mb, status,
            duration_sec=None, flagged=None, error=None,
            top_share=None, input_mb=None, window_days=None):
    with psycopg.connect(
        host="localhost",
        port=5432,
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    ) as conn:
        conn.execute(
            """
            INSERT INTO job_runs
              (job_name, started_at, input_rows, executor_memory_mb, status,
               duration_sec, flagged_accounts, error_message,
               top_account_share, input_mb, window_days)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (job_name, started_at, input_rows, memory_mb, status,
             duration_sec, flagged, error, top_share, input_mb, window_days),
        )
