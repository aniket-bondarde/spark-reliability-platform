# Project log: Spark Reliability Platform

## Goal
Record every Spark job run (data size, skew, memory, pass/fail), learn from
the history which settings cause failures, then predict failures and
recommend memory settings before a job runs. Synthetic data only.

## Environment (Windows 11, Latitude 7400, i7-8665U, 8 GB RAM)
- WSL2 Ubuntu 24.04, memory capped at 4 GB in C:\Users\<me>\.wslconfig
- Docker Engine installed INSIDE Ubuntu (Docker Desktop is not used)
- Java 17, Python 3.12 venv at .venv, PySpark 4.1.x, Spark in local[2] mode
- PostgreSQL 17 in Docker (container pg, volume pgdata, 512 MB limit)
- Repo: github.com/aniket-bondarde/spark-reliability-platform
- DB user: postgres, DB: reliability (password in .env, never committed)

## Start of every session
  sudo service docker start
  cd ~/spark-reliability-platform
  source .venv/bin/activate
  docker compose up -d
  docker ps

## End of every session
  docker compose down      (NEVER add -v, it deletes the data)
  then in PowerShell: wsl --shutdown

## Files
- src/generate_data.py   fake transactions (--rows --skew --out)
- src/aml_job.py         Spark job: per-account totals, flags suspicious
                         accounts, logs the run to PostgreSQL
                         (--input --memory --output)
- src/db.py              writes one row into job_runs
- src/run_experiments.py runs 6 datasets x 4 memory sizes = 24 runs
- data/ and output/ are not in Git

## Datasets in data/
tx_1m_skew0, tx_2m_skew0, tx_4m_skew0, tx_2m_skew1, tx_2m_skew15, tx_4m_skew1

## Table job_runs
run_id, job_name, started_at, input_rows, executor_memory_mb, status,
duration_sec, flagged_accounts, error_message, top_account_share, input_mb

## Status
- DONE: setup, GitHub, PostgreSQL, data generator, Spark job, run logging
- DONE: first 24 experiments. Result: ALL SUCCESS (job too light)
- DONE (Step R): skew and size columns exist, code records them.
  Test: tx_2m_skew15 at 1g passes in about 15 s, top_share 38.58 percent
- Old runs in job_runs have no skew data and must be deleted

## Next steps
- Step S: delete old runs, make the job heavier (self-join) so failures happen
- Step T: re-run the experiments, read the results with SQL
- Then: features, failure classifier, memory regressor
- Then: FastAPI recommender, Grafana, Airflow, Kafka, Iceberg, dbt,
  Kubernetes (k3d), AWS + Terraform, CI/CD, README with results
- Pin pandas below 3 (PySpark warns it does not fully support pandas 3)

## Progress: about 22 percent

## Rules
- Synthetic data only. Never real bank or employer data.
- Do not run Spark and heavy apps together (8 GB RAM).
## Notes for the assistant
- User is a beginner-friendly learner: one step at a time, simple words.
- Long pastes into the terminal sometimes get cut. For big files, use VS Code.
- Docker runs inside Ubuntu, not Docker Desktop.
- AWS launched an open-weight model, Amazon Ergo (Dec 2026). Optional later
  idea: an AI feature that explains failed Spark runs in plain English.

## Update: second experiment complete
- 54 runs in job_runs (9 datasets x 2 windows x 3 memory sizes), 54 unique combos.
- Added datasets: tx_2m_skew12 (top share 0.208), tx_2m_skew135 (0.299),
  tx_3m_skew12 (0.208, 3M rows).
- Laptop switched off once during the run; runner resumed. Checking for
  damaged runs (duration > 150 s or FAILED) before modelling.
- Next: build feature table, train duration regressor and SLA-breach
  classifier, evaluate with MAE and a held-out skew level.

## Update: first model results (src/train_duration.py)
- Duration regressor, leave-one-dataset-out CV on 54 runs (9 datasets):
  baseline MAE 30.3 s, linear 14.3 s, random forest 10.5 s.
- Forest importance: max_acct_rows 0.71, top_account_share 0.16,
  window_days 0.10, executor_memory_mb 0.02 (memory has almost no effect).
- Forest beat baseline on 8 of 9 datasets; linear beat forest on 3.
- Limits: ~18 distinct setups, one laptop, local mode, synthetic data.
- Next: choose SLA threshold, train breach classifier, save model, build API.

## Update: SLA classifier (src/train_sla.py)
- Threshold 60 s (assumed batch-window limit): 21 breaches, 33 on time.
- Leave-one-dataset-out: never-alarm baseline recall 0.00;
  classifier caught 18, missed 3, 3 false alarms (recall 0.86, precision 0.86);
  regressor alarm caught 18, missed 3, 1 false alarm (recall 0.86, precision 0.95).
- Errors cluster in the two skew-0.208 datasets near the threshold.
- Caveat: all breaches come from 4 datasets; scores are rough.
- Chosen for the API: regressor alarm. Final script: src/train_final.py
  (features: input_rows, top_account_share, window_days, max_acct_rows;
  saves models/duration_model.joblib and models/model_meta.json).
- Next: FastAPI service that returns predicted seconds + breach flag,
  with a warning outside the training range.
