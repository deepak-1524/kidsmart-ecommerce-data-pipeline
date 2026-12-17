"""Sends waiting outbox rows to Kafka. Run only one copy."""
import os, sys, json, time, logging, csv
from pathlib import Path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "backend"))
from sqlalchemy import select
from app.db import Session, Outbox, Product, Category, Inventory, now

def publish_pending(producer, sessions=Session, limit=100):
    sent = 0
    with sessions() as s:
        for e in s.scalars(select(Outbox).where(Outbox.published_at.is_(None)).order_by(Outbox.id).limit(limit)):
            key = str(e.payload.get("customer_id") or e.event_id)
            producer.send(e.topic, key=key.encode(), value=json.dumps(e.payload).encode()).get(timeout=15)  # wait for Kafka
            e.published_at = now(); s.commit(); sent += 1
    return sent

def write_snapshot(sessions=Session):
    """Current products and stock for the inventory report."""
    path = Path(__file__).resolve().parents[1] / "airflow/include/data/snapshot/products.csv"
    path.parent.mkdir(parents=True, exist_ok=True); tmp = path.with_suffix(".tmp")
    with sessions() as s, open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f); w.writerow(["product_id", "name", "category", "price", "discount", "stock"])
        q = select(Product.id, Product.name, Category.name, Product.price, Product.discount, Inventory.stock).join(Category).join(Inventory).where(Product.active)
        w.writerows(s.execute(q))
    os.replace(tmp, path)

def main():
    if not os.getenv("DATABASE_URL"): sys.exit("Set DATABASE_URL first (see README)")
    from kafka import KafkaProducer
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    producer = None
    while True:
        try:
            producer = producer or KafkaProducer(bootstrap_servers=os.getenv("KAFKA_SERVERS", "localhost:9092"), acks="all", retries=5, max_in_flight_requests_per_connection=1)
            write_snapshot()
            n = publish_pending(producer)
            if n: logging.info("published %s events", n)
            time.sleep(2)
        except KeyboardInterrupt: break
        except Exception as ex:
            logging.error("publish failed, retrying in 5s: %s", ex); time.sleep(5)
if __name__ == "__main__": main()
