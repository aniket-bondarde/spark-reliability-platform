# Project log: Spark Reliability Platform

## Goal
Record every Spark job run (data size, skew, window, memory, duration, status),
learn from the history, and predict BEFORE launch how long a run will take and
whether it will breach a deadline (SLA). Synthetic data only, never real bank
or employer data. Portfolio project for Data Engineer / Big Data roles.

## Environment
- Windows 11, Dell Latitude 7400, i7-8665U, 8 GB RAM (the bottleneck)
- WSL2 Ubuntu 24.04, memory capped at 4 GB in C:\Users\<me>\.wslconfig
- Docker Engine installed INSIDE Ubuntu (Docker Desktop is NOT used)
- Java 17, Python 3.12 venv at .venv, PySpark 4.1.x (local[2] mode)
- PostgreSQL 17 in Docker: container pg, volume pgdata, 512 MB limit
- DB user postgres, database reliability, password in .env (never committed)
- GitHub: github.com/aniket-bondarde/spark-reliability-platform

## Start of every session (in Ubuntu)
  sudo service docker start
  cd ~/spark-reliability-platform
  source .venv/bin/activate        (prompt must show (.venv))
  docker compose up -d
  docker ps                        (pg must be Up)

## End of every session
  git add . ; git commit -m "msg" ; git push
  docker compose down              (NEVER add -v, it deletes the data)
  PowerShell: wsl --shutdown

## Open the shells
  psql:    docker exec -it pg psql -U postgres -d reliability
           (inside: \dt  \d job_runs  \q to quit)
  python:  python -i src/pyshell.py   (loads df = job_runs table; exit() to quit)
  pyspark: pyspark   (heavy on RAM, never while experiments run)

## Files (src/)
- generate_data.py    fake transactions: --rows --skew --out
- aml_job.py          Spark job: --input --memory --output --heavy --window-days
                      heavy = rolling-window sum per account; logs run to job_runs
- db.py               log_run(): inserts one row into job_runs
- run_experiments.py  runs all datasets x windows x memory, 180 s timeout,
                      kills leftover Java, skips runs already in the table (resumable)
- train_duration.py   compares baseline / linear / random forest (duration)
- train_sla.py        SLA-breach classifier vs regressor alarm
- train_final.py      final model; saves models/duration_model.joblib
                      and models/model_meta.json (models/ is not in Git)
- pyshell.py          helper for the Python shell
- data/, output/, models/ are not in Git

## Datasets (data/), top share = largest account's share of rows
tx_1m_skew0 (0.0), tx_2m_skew0 (0.0), tx_4m_skew0 (0.0),
tx_2m_skew1 (0.102), tx_4m_skew1 (0.102),
tx_2m_skew12 (0.208), tx_3m_skew12 (0.208), tx_2m_skew135 (0.299),
tx_2m_skew15 (0.386). tx_4m_skew15 exists but is too heavy (over 300 s).

## Table job_runs
run_id, job_name, started_at, input_rows, executor_memory_mb, status,
duration_sec, flagged_accounts, error_message, top_account_share, input_mb,
window_days. Current data: 54 rows, job_name aml_job_heavy
(9 datasets x window 1 or 2 days x memory 512m, 1g, 2g), all SUCCESS.

## Results so far
- First light job and first 24 runs: all SUCCESS. Job too light.
- Heavy job (rolling window per account) with window 30 days: never finished.
  Window 1 or 2 days works.
- Memory has almost no effect (Spark spills to disk in local mode).
  Duration is driven by the busiest account's size (rows x top share) and window.
- Duration model, leave-one-dataset-out CV, 54 runs, 9 datasets:
  baseline MAE 30.3 s, linear 14.3 s, random forest 10.5 s.
  Forest importance: max_acct_rows 0.71, top_account_share 0.16,
  window_days 0.10, memory 0.02.
- SLA threshold 60 s (assumed batch-window limit): 21 breaches, 33 on time.
  Never-alarm baseline recall 0. Classifier caught 18, missed 3, 3 false alarms.
  Regressor alarm caught 18, missed 3, 1 false alarm. Errors cluster in the
  two skew-0.208 datasets near the threshold.

## Honest limits (keep these in the README)
- Only about 18 distinct setups; all breaches come from 4 datasets.
- One laptop, local mode, synthetic data. Method transfers, numbers do not.
- 60 s threshold chosen after seeing the data, so scores are slightly optimistic.
- Random forest cannot predict above durations it has seen.

## Status
- DONE: setup, GitHub, PostgreSQL, data generator, Spark jobs, run logging,
  experiment runner, duration model, SLA classifier
- CREATED, RESULT NOT CONFIRMED: src/train_final.py (check its printed line
  against MAE 10.5 s, caught 18, missed 3, 1 false alarm)
- Progress: about 35 percent of the full plan

## Next steps
1. Run and verify train_final.py
2. FastAPI service: input rows, skew, window -> predicted seconds + breach
   flag; warn when inputs are outside the training range (rows 1M-4M,
   skew 0-0.386, window 1-2 days)
3. Pin pandas below 3 (PySpark warns it does not fully support pandas 3)
4. Dashboard (Grafana), Airflow scheduling, Kafka, Iceberg, dbt, Kubernetes
   (k3d), AWS + Terraform, GitHub Actions CI, README with architecture
   diagram and the results above
5. Optional: AI explainer for failed runs (e.g. Amazon Ergo via Bedrock,
   announced Dec 2026), synthetic error messages only, set a billing alert

## Gotchas learned
- Activate the venv in every new Ubuntu window or "python" is not found (exit 127).
- Exit code 124 means timeout stopped the job. An empty job_runs after a run
  means it did not finish; success always prints SUCCESS and saves a row.
- Spark progress bars garble output; append 2>/dev/null to hide them.
- Long pastes into the terminal can get cut; use VS Code (code file.py).
- Docker Desktop's WSL link broke earlier; Docker now runs inside Ubuntu.
- Always check "ps aux | grep -c [a]ml_job" is 0 before a new run.

## How the assistant should work with me
One step at a time, simple words, exact copy-paste commands, explain what each
step does and why, keep it light for 8 GB RAM, current widely used tools,
be honest about weak results. Wait for me to finish each step.

## Reminder
Every new Ubuntu window needs: source .venv/bin/activate before any python command.
