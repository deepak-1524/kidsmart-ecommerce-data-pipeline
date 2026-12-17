"""Kafka -> raw JSONL. The offset is committed only AFTER the data is on disk."""
import os, json, logging
from datetime import datetime, timezone
from pathlib import Path

TOPICS = [f"{t}_events" for t in ["user", "product", "cart", "order", "payment", "review"]]
RAW = Path(os.getenv("RAW_DIR", Path(__file__).resolve().parents[1] / "airflow/include/data/raw"))

def append(path, line):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(line + "\n"); f.flush(); os.fsync(f.fileno())

def save(msg, root=RAW):
    day = datetime.now(timezone.utc).date().isoformat()
    try:
        event = json.loads(msg.value)
        if not isinstance(event, dict) or not event.get("event_id"): raise ValueError("no event_id")
    except ValueError as ex:
        append(root.parent / "dead_letter" / f"{day}.jsonl", json.dumps({"topic": msg.topic, "offset": msg.offset, "error": str(ex), "value": msg.value.decode(errors="replace")}))
        return
    append(root / msg.topic / f"{day}.jsonl", json.dumps(event))

def handle(consumer, batch, root=RAW):
    n = 0
    for messages in batch.values():
        for m in messages: save(m, root); n += 1
    if n: consumer.commit()
    return n

def main():
    from kafka import KafkaConsumer
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    c = KafkaConsumer(*TOPICS, bootstrap_servers=os.getenv("KAFKA_SERVERS", "localhost:9092"), group_id="kidsmart-raw-writer", enable_auto_commit=False, auto_offset_reset="earliest")
    logging.info("writing to %s", RAW)
    try:
        while True:  # a disk error stops the program without committing, so nothing is lost
            n = handle(c, c.poll(timeout_ms=1000))
            if n: logging.info("saved %s messages", n)
    except KeyboardInterrupt: pass
    finally: c.close(autocommit=False)
if __name__ == "__main__": main()
