import csv
import random
import os

def create_dataset(filename, num_visitors, events_per_visitor_max, cart_prob, buy_prob, seed):
    random.seed(seed)
    base_ts = 1435000000000
    rows = []
    txn_counter = 50000

    for v in range(1, num_visitors + 1):
        visitor_id = 900000 + v
        ts = base_ts + random.randint(0, 86400 * 14 * 1000)
        num_views = random.randint(2, events_per_visitor_max)
        session_items = [random.randint(2000, 3500) for _ in range(num_views)]

        for item in session_items:
            ts += random.randint(5000, 120000)
            rows.append([ts, visitor_id, "view", item, ""])

            if random.random() < cart_prob:
                ts += random.randint(3000, 60000)
                rows.append([ts, visitor_id, "addtocart", item, ""])

                if random.random() < buy_prob:
                    ts += random.randint(10000, 180000)
                    txn_counter += 1
                    rows.append([ts, visitor_id, "transaction", item, txn_counter])

    rows.sort(key=lambda r: r[0])
    os.makedirs(os.path.dirname(filename), exist_ok=True)
    with open(filename, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["timestamp", "visitorid", "event", "itemid", "transactionid"])
        writer.writerows(rows)
    print(f"Generated {filename}: {len(rows):,} events")

out_dir = os.path.expanduser("~/ecommerce-bigdata/data")
create_dataset(f"{out_dir}/demo_flash_sale.csv", num_visitors=4000, events_per_visitor_max=8, cart_prob=0.18, buy_prob=0.45, seed=42)
create_dataset(f"{out_dir}/demo_weekend_traffic.csv", num_visitors=8000, events_per_visitor_max=10, cart_prob=0.09, buy_prob=0.25, seed=99)
