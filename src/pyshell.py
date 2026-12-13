import os

import pandas as pd
import psycopg
from dotenv import load_dotenv

load_dotenv()
conn = psycopg.connect(
    host="localhost",
    port=5432,
    dbname=os.environ["POSTGRES_DB"],
    user=os.environ["POSTGRES_USER"],
    password=os.environ["POSTGRES_PASSWORD"],
)
cur = conn.execute("SELECT * FROM job_runs ORDER BY run_id")
df = pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])
print("Loaded df with", len(df), "rows. Try: df.head(), df.describe(), df.groupby('window_days').duration_sec.mean()")
