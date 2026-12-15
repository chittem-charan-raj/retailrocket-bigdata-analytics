#!/usr/bin/env python3
"""Generate a SYNTHETIC dataset with the RetailRocket events.csv schema, for testing the
pipeline when the real data is not available.  NOT a substitute for the real dataset in the
final report - download the real one from Kaggle (see README).

Usage: python3 data/generate_sample_data.py [n_visitors=50000] [out=data/events_sample.csv]
"""
import sys, random, csv

n_visitors = int(sys.argv[1]) if len(sys.argv) > 1 else 50000
out = sys.argv[2] if len(sys.argv) > 2 else "data/events_sample.csv"
random.seed(7)
DAY = 86_400_000
T0 = 1_430_000_000_000          # ~ May 2015, like RetailRocket
N_ITEMS, DAYS = 5000, 120
# popular items get most traffic (Zipf-like)
weights = [1.0 / (i + 1) ** 0.8 for i in range(N_ITEMS)]
items = list(range(1000, 1000 + N_ITEMS))

rows, txn_id = [], 1
for v in range(1, n_visitors + 1):
    intent = random.betavariate(0.6, 6)            # latent buying intent in [0,1], mostly low
    sessions = 1 + int(random.expovariate(1 / (1 + 6 * intent)))
    for _ in range(sessions):
        start = T0 + random.randrange(DAYS) * DAY + random.randrange(DAY)
        t = start
        for it in random.choices(items, weights, k=1 + int(random.expovariate(1 / 3))):
            t += random.randrange(5_000, 120_000)
            rows.append((t, v, "view", it, ""))
            if random.random() < 0.02 + 0.35 * intent:
                t += random.randrange(5_000, 60_000)
                rows.append((t, v, "addtocart", it, ""))
                if random.random() < 0.10 + 0.6 * intent:
                    t += random.randrange(30_000, 600_000)
                    rows.append((t, v, "transaction", it, f"{txn_id}.0"))
                    txn_id += 1

rows.sort()
with open(out, "w", newline="") as f:
    w = csv.writer(f, lineterminator="\n")
    w.writerow(["timestamp", "visitorid", "event", "itemid", "transactionid"])
    w.writerows(rows)
print(f"wrote {len(rows):,} events for {n_visitors:,} visitors -> {out}")
