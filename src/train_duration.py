import os

import numpy as np
import pandas as pd
import psycopg
from dotenv import load_dotenv
from sklearn.dummy import DummyRegressor
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error
from sklearn.model_selection import LeaveOneGroupOut

load_dotenv()

with psycopg.connect(
    host="localhost",
    port=5432,
    dbname=os.environ["POSTGRES_DB"],
    user=os.environ["POSTGRES_USER"],
    password=os.environ["POSTGRES_PASSWORD"],
) as conn:
    cur = conn.execute(
        """
        SELECT input_rows, top_account_share, input_mb, window_days,
               executor_memory_mb, duration_sec
        FROM job_runs
        WHERE status = 'SUCCESS' AND job_name = 'aml_job_heavy'
        """
    )
    cols = [d.name for d in cur.description]
    df = pd.DataFrame(cur.fetchall(), columns=cols).astype(float)

print("runs used:", len(df))

df["max_acct_rows"] = df["input_rows"] * df["top_account_share"]
groups = (df["input_rows"].astype(int).astype(str) + "_"
          + df["top_account_share"].round(3).astype(str))

ALL = ["input_rows", "top_account_share", "input_mb", "window_days",
       "executor_memory_mb", "max_acct_rows"]
LINEAR = ["max_acct_rows", "window_days", "input_rows"]

models = {
    "baseline (always the mean)": (DummyRegressor(), ALL),
    "linear (3 features)": (LinearRegression(), LINEAR),
    "random forest (all features)": (
        RandomForestRegressor(n_estimators=200, random_state=0), ALL),
}

y = df["duration_sec"]
logo = LeaveOneGroupOut()

for name, (model, feats) in models.items():
    preds = pd.Series(index=df.index, dtype=float)
    for train_idx, test_idx in logo.split(df, y, groups):
        model.fit(df.iloc[train_idx][feats], y.iloc[train_idx])
        preds.iloc[test_idx] = model.predict(df.iloc[test_idx][feats])
    mae = mean_absolute_error(y, preds)
    print(f"\n{name}: MAE = {mae:.1f} s")
    per_group = (preds - y).abs().groupby(groups).mean().round(1)
    print(per_group.to_string())

rf = RandomForestRegressor(n_estimators=200, random_state=0)
rf.fit(df[ALL], y)
print("\nrandom forest feature importance:")
for f, imp in sorted(zip(ALL, rf.feature_importances_), key=lambda t: -t[1]):
    print(f"  {f:20s} {imp:.3f}")
