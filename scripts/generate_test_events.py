"""Test-data generator. Writes FAKE events in the same format the website produces, so the ETL can be tested without shopping.
Event ids start with TEST- so they are easy to tell apart. Example (Ubuntu, project folder):
    python scripts/generate_test_events.py --orders 50 --seed 1
It can also add repeated events and broken rows on purpose (--bad) to prove the ETL handles them."""
import argparse, json, random, uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CATALOG = [(1, "Spinning Top", "Toys", 149), (4, "Abacus", "Educational Toys", 280), (7, "Baby Walker", "Baby Products", 950), (22, "Sneakers", "Kids Footwear", 780),
           (25, "Ludo", "Board Games", 320), (34, "Racing Car", "Remote-Controlled Cars", 1250), (40, "Block Set", "Building Blocks", 600), (46, "Story Collection", "Children's Books", 210)]
TOPIC = {"USER": "user_events", "ORDER": "order_events", "PAYMENT": "payment_events"}

def generate(orders=20, seed=1, bad=False, days=10, now=None):
    """Returns (events, expected). `expected` is worked out here, independently of the ETL, so tests can compare."""
    rnd, now = random.Random(seed), now or datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)
    events, n, expected = [], 0, {"revenue": 0.0, "orders": 0, "cancelled": 0, "customers": set()}
    def ev(kind, ts, **d):
        nonlocal n; n += 1
        return {"event_id": f"TEST-{seed}-{n:05d}", "event_type": kind, "event_timestamp": ts.isoformat(), **d}
    for c in range(1, max(2, orders // 4) + 1):
        events.append(ev("USER_REGISTERED", now - timedelta(days=days + 1), customer_id=900000 + seed * 100 + c))
        expected["customers"].add(900000 + seed * 100 + c)
    for o in range(orders):
        ts = now - timedelta(days=rnd.randint(0, days), minutes=rnd.randint(0, 1000)); oid = 800000 + seed * 1000 + o
        cust = 900000 + seed * 100 + rnd.randint(1, max(2, orders // 4))
        lines = [dict(product_id=p, product_name=nm, category=cat, quantity=rnd.randint(1, 3), unit_price=float(pr)) for p, nm, cat, pr in rnd.sample(CATALOG, rnd.randint(1, 3))]
        total = round(sum(l["quantity"] * l["unit_price"] for l in lines), 2)
        events.append(ev("ORDER_CREATED", ts, customer_id=cust, order_id=oid, items=lines, total_amount=total, payment_status="SUCCESS"))
        events.append(ev("PAYMENT_SUCCESS", ts + timedelta(seconds=5), customer_id=cust, order_id=oid, amount=total))
        expected["orders"] += 1
        if rnd.random() < 0.2: events.append(ev("ORDER_CANCELLED", ts + timedelta(hours=1), customer_id=cust, order_id=oid, total_amount=total)); expected["cancelled"] += 1
        else: expected["revenue"] = round(expected["revenue"] + total, 2)
    if bad:
        events.append(events[3] | {})                                                   # exact repeat of an event (same event_id)
        events.append(ev("ORDER_CREATED", now, customer_id=1, order_id=1, items=[dict(product_id=1, product_name="Bad", category="Toys", quantity=-2, unit_price=10.0)]))
        events.append(ev("ORDER_CREATED", now, customer_id=1, order_id=2, items=[dict(product_id=1, product_name="Bad", category="Toys", quantity=1, unit_price="abc")]))
    expected["customers"] = len(expected["customers"]); expected["orders"] -= expected["cancelled"]; expected["orders_placed"] = expected["orders"] + expected["cancelled"]
    return events, expected

def write(events, raw_dir):
    """Same layout as the real consumer: raw/<topic>/<day>.jsonl"""
    for e in events:
        topic = TOPIC.get(e["event_type"].split("_")[0], "order_events")
        f = Path(raw_dir) / topic / f"test_{e['event_id'].split('-')[1]}.jsonl"; f.parent.mkdir(parents=True, exist_ok=True)
        with open(f, "a", encoding="utf-8") as h: h.write(json.dumps(e) + "\n")

if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--orders", type=int, default=20); ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--bad", action="store_true"); ap.add_argument("--raw-dir", default=str(ROOT / "airflow/include/data/raw"))
    a = ap.parse_args(); evs, exp = generate(a.orders, a.seed, a.bad); write(evs, a.raw_dir)
    print(f"Wrote {len(evs)} test events to {a.raw_dir}")
    print(f"Expected after ETL (not cancelled): revenue {exp['revenue']}, orders {exp['orders']}, cancelled {exp['cancelled']}")
