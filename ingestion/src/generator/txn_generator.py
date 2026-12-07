"""Synthetic card-transaction generator for the RTML workshop (replaces the Kafka producer).

One run of this script is the whole traffic generator: it writes one JSON-lines file to a Unity Catalog
Volume every `--interval_seconds` (each file has txns_per_file +/- 40% rows, random) and stops by itself after `--duration_minutes` (default 120 = 2 hours).
The loop is inside the run. Nothing schedules it.

Each file is written under a hidden name (`_inflight_*`, ignored by Auto Loader) and renamed when complete,
so the pipeline never reads a half-written file.

The record layout matches the workshop notebook's `make_transactions()`, so the files this job writes and
the ones the notebook writes for the Lab 5b card-testing burst look the same to the pipeline.
"""
import argparse
import json
import os
import random
import signal
import time
import uuid
from datetime import datetime, timedelta, timezone

CATEGORIES = ["grocery", "electronics", "travel", "dining", "gas", "entertainment", "online_retail"]
COUNTRIES = ["US", "UK", "DE", "FR", "JP", "BR", "IN"]
N_CUSTOMERS = 5000
N_MERCHANTS = 500
FRAUD_RATE = 0.02  # P(fraud | online and amount > 1200)


def make_transactions(n, spread_seconds):
    """n normal transactions with timestamps spread over the last `spread_seconds` (never in the future)."""
    now = datetime.now(timezone.utc)
    rows = []
    for _ in range(n):
        ts = now - timedelta(seconds=random.uniform(0, spread_seconds))
        amount = round(random.uniform(1, 2000), 2)
        is_online = random.random() > 0.6
        rows.append({
            "transaction_id": str(uuid.uuid4()),
            "customer_id": f"CUST_{random.randrange(N_CUSTOMERS)}",
            "merchant_id": f"MERCH_{random.randrange(N_MERCHANTS)}",
            "transaction_amount": amount,
            "transaction_timestamp": ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
            "merchant_category": random.choice(CATEGORIES),
            "is_online": is_online,
            "country_code": random.choice(COUNTRIES),
            # Synthetic label carried in the event (in production labels arrive later, as chargebacks).
            # Learnable signal: online + high amount is risky. The other signal, bursts of transactions on one
            # customer, lives in the labeled history and in the Lab 5b card-testing burst.
            "is_fraud": int(is_online and amount > 1200 and random.random() < FRAUD_RATE),
        })
    return rows


def rows_in_file(txns_per_file, variation_pct):
    """Random file size: txns_per_file varied uniformly by +/- variation_pct percent (at least 1 row)."""
    factor = 1 + random.uniform(-variation_pct, variation_pct) / 100
    return max(1, round(txns_per_file * factor))


def write_file(landing_path, rows):
    """Write rows as JSON lines, atomically (hidden temp name, then rename)."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
    final = os.path.join(landing_path, f"txns_{stamp}_{uuid.uuid4().hex[:6]}.json")
    tmp = os.path.join(landing_path, f"_inflight_{os.path.basename(final)}")
    with open(tmp, "w") as f:
        f.write("\n".join(json.dumps(r) for r in rows) + "\n")
    os.rename(tmp, final)
    return final


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--landing_path", required=True, help="UC Volume path, e.g. /Volumes/<catalog>/<schema>/landing")
    p.add_argument("--duration_minutes", type=float, default=120)
    p.add_argument("--interval_seconds", type=float, default=1)
    p.add_argument("--txns_per_file", type=int, default=4,
                   help="average rows per file; each file gets a random size within +/- variation_pct of this")
    p.add_argument("--variation_pct", type=float, default=40,
                   help="each file has txns_per_file * uniform(1 - v/100, 1 + v/100) rows (default 40: -40%% to +40%%)")
    a = p.parse_args()

    if not os.path.isdir(a.landing_path):
        raise SystemExit(f"Landing path {a.landing_path} does not exist. Deploy the ingestion bundle first (it creates the Volume).")

    stop = {"now": False}

    def _stop(signum, _frame):
        stop["now"] = True
        print(f"signal {signum} received: finishing the current tick and stopping")

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    start = time.time()
    deadline = start + a.duration_minutes * 60
    next_tick = start
    files = rows_sent = 0
    lo = max(1, round(a.txns_per_file * (1 - a.variation_pct / 100)))
    hi = round(a.txns_per_file * (1 + a.variation_pct / 100))
    print(f"Generating {lo}-{hi} txns per file (avg {a.txns_per_file}, +/-{a.variation_pct:g}%) every "
          f"{a.interval_seconds:g}s for {a.duration_minutes:g} min into {a.landing_path}")

    while not stop["now"] and time.time() < deadline:
        n = rows_in_file(a.txns_per_file, a.variation_pct)
        write_file(a.landing_path, make_transactions(n, spread_seconds=a.interval_seconds))
        files += 1
        rows_sent += n
        if files % max(1, round(60 / a.interval_seconds)) == 0:   # about once a minute
            elapsed = (time.time() - start) / 60
            print(f"  {files:,} files / {rows_sent:,} txns after {elapsed:.1f} min")

        # Fixed cadence: schedule from the planned tick, not from "now", so writes don't drift.
        next_tick += a.interval_seconds
        sleep_for = min(next_tick, deadline) - time.time()
        if sleep_for > 0:
            time.sleep(sleep_for)

    elapsed = (time.time() - start) / 60
    reason = "stopped by signal" if stop["now"] else "duration reached"
    print(f"Done ({reason}): {files:,} files / {rows_sent:,} txns in {elapsed:.1f} min")


if __name__ == "__main__":
    main()
