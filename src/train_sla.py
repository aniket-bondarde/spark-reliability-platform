import os

import pandas as pd
import psycopg
from dotenv import load_dotenv
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import RandomForestClassifier, RandomForestRegressor
from sklearn.metrics import (confusion_matrix, f1_score, precision_score,
                             recall_score)
from sklearn.model_selection import LeaveOneGroupOut

THRESHOLD = 60  # seconds; an assumed batch-window limit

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

df["max_acct_rows"] = df["input_rows"] * df["top_account_share"]
groups = (df["input_rows"].astype(int).astype(str) + "_"
          + df["top_account_share"].round(3).astype(str))

FEATURES = ["input_rows", "top_account_share", "input_mb", "window_days",
            "executor_memory_mb", "max_acct_rows"]

y_secs = df["duration_sec"]
y_breach = (y_secs > THRESHOLD).astype(int)
print(f"runs: {len(df)}  breaches (> {THRESHOLD}s): {y_breach.sum()}  "
      f"on time: {(1 - y_breach).sum()}")

logo = LeaveOneGroupOut()
pred_base = pd.Series(0, index=df.index)
pred_clf = pd.Series(0, index=df.index)
pred_reg = pd.Series(0, index=df.index)

for train_idx, test_idx in logo.split(df, y_breach, groups):
    X_train, X_test = df.iloc[train_idx][FEATURES], df.iloc[test_idx][FEATURES]

    base = DummyClassifier(strategy="constant", constant=0)
    base.fit(X_train, y_breach.iloc[train_idx])
    pred_base.iloc[test_idx] = base.predict(X_test)

    clf = RandomForestClassifier(n_estimators=200, random_state=0,
                                 class_weight="balanced")
    clf.fit(X_train, y_breach.iloc[train_idx])
    pred_clf.iloc[test_idx] = clf.predict(X_test)

    reg = RandomForestRegressor(n_estimators=200, random_state=0)
    reg.fit(X_train, y_secs.iloc[train_idx])
    pred_reg.iloc[test_idx] = (reg.predict(X_test) > THRESHOLD).astype(int)

results = {
    "baseline (never alarm)": pred_base,
    "classifier": pred_clf,
    "regressor alarm": pred_reg,
}

for name, pred in results.items():
    tn, fp, fn, tp = confusion_matrix(y_breach, pred, labels=[0, 1]).ravel()
    print(f"\n{name}")
    print(f"  caught breaches: {tp}   missed breaches: {fn}   "
          f"false alarms: {fp}   correct on-time: {tn}")
    print(f"  recall {recall_score(y_breach, pred, zero_division=0):.2f}   "
          f"precision {precision_score(y_breach, pred, zero_division=0):.2f}   "
          f"F1 {f1_score(y_breach, pred, zero_division=0):.2f}")

print("\nper dataset (classifier): actual breaches vs predicted breaches")
table = pd.DataFrame({"actual": y_breach, "predicted": pred_clf,
                      "group": groups}).groupby("group").sum()
print(table.to_string())
