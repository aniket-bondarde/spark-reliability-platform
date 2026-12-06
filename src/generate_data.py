import argparse
import numpy as np
import pandas as pd

parser = argparse.ArgumentParser()
parser.add_argument("--rows", type=int, default=1_000_000)
parser.add_argument("--accounts", type=int, default=10_000)
parser.add_argument("--skew", type=float, default=0.0,
                    help="0 = even, 1+ = a few accounts dominate")
parser.add_argument("--out", default="data/transactions.parquet")
args = parser.parse_args()

rng = np.random.default_rng(42)

ranks = np.arange(1, args.accounts + 1)
weights = 1.0 / np.power(ranks, args.skew)
weights = weights / weights.sum()

account_idx = rng.choice(args.accounts, size=args.rows, p=weights)

df = pd.DataFrame({
    "txn_id": np.arange(args.rows),
    "account_id": [f"ACC{i:06d}" for i in account_idx],
    "amount": np.round(rng.lognormal(mean=6, sigma=1.2, size=args.rows), 2),
    "txn_type": rng.choice(["DEPOSIT", "WITHDRAWAL", "TRANSFER", "PAYMENT"],
                           size=args.rows),
    "txn_time": pd.Timestamp("2026-01-01")
                + pd.to_timedelta(rng.integers(0, 365 * 24 * 3600, args.rows),
                                  unit="s"),
})

df.to_parquet(args.out, index=False)
print(f"Wrote {len(df):,} rows to {args.out}")
print(f"Top account share: {df['account_id'].value_counts(normalize=True).iloc[0]:.2%}")
