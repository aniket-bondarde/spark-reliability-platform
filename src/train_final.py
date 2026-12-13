import json
import os

import joblib
import pandas as pd
import psycopg
from dotenv import load_dotenv
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import mean_absolute_error
from sklearn.model_selection import LeaveOneGroupOut

THRESHOLD = 60
FEATURES = ["input_rows", "top_account_share", "window_days", "max_acct_rows"]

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
        SELECT input_rows, top_account_share, window_days, duration_sec
        FROM job_runs
        WHERE status = 'SUCCESS' AND job_name = 'aml_job_heavy'
        """
    )
    cols = [d.name for d in cur.description]
    df = pd.DataFrame(cur.fetchall(), columns=cols).astype(float)

df["max_acct_rows"] = df["input_rows"] * df["top_account_share"]
groups = (df["input_rows"].astype(int).astype(str) + "_"
          + df["top_account_share"].round(3).astype(str))
y = df["duration_sec"]

# 1. Re-check the smaller feature set with the same strict test
preds = pd.Series(index=df.index, dtype=float)
for train_idx, test_idx in LeaveOneGroupOut().split(df, y, groups):
    m = RandomForestRegressor(n_estimators=200, random_state=0)
    m.fit(df.iloc[train_idx][FEATURES], y.iloc[train_idx])
    preds.iloc[test_idx] = m.predict(df.iloc[test_idx][FEATURES])

mae = mean_absolute_error(y, preds)
alarm = preds > THRESHOLD
breach = y > THRESHOLD
caught = int((alarm & breach).sum())
missed = int((~alarm & breach).sum())
false_alarms = int((alarm & ~breach).sum())
print(f"features: {FEATURES}")
print(f"MAE {mae:.1f} s | caught {caught} | missed {missed} "
      f"| false alarms {false_alarms}")

# 2. Train on all runs and save
model = RandomForestRegressor(n_estimators=200, random_state=0)
model.fit(df[FEATURES], y)

os.makedirs("models", exist_ok=True)
joblib.dump(model, "models/duration_model.joblib")

meta = {
    "features": FEATURES,
    "threshold_sec": THRESHOLD,
    "cv_mae_sec": round(float(mae), 1),
    "cv_caught": caught,
    "cv_missed": missed,
    "cv_false_alarms": false_alarms,
    "train_runs": int(len(df)),
    "train_range": {
        "input_rows": [int(df["input_rows"].min()), int(df["input_rows"].max())],
        "top_account_share": [round(float(df["top_account_share"].min()), 4),
                              round(float(df["top_account_share"].max()), 4)],
        "window_days": sorted(int(v) for v in df["window_days"].unique()),
        "max_duration_sec": round(float(y.max()), 1),
    },
}
with open("models/model_meta.json", "w") as f:
    json.dump(meta, f, indent=2)

print("saved models/duration_model.joblib and models/model_meta.json")
