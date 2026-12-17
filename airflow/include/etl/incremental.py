"""Incremental reading of raw events. Safe to retry: nothing is marked done until commit()."""
import json, os
from datetime import datetime
from pathlib import Path

DATA = Path(os.getenv("KIDSMART_DATA", Path(__file__).resolve().parents[1] / "data"))
REQUIRED = ("event_id", "event_type", "event_timestamp")

def _json(path, default):
    return json.loads(path.read_text()) if path.exists() else default

def _write(path, obj):  # atomic: never leaves a half-written file
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp"); tmp.write_text(json.dumps(obj)); os.replace(tmp, path)

def _checkpoint(): return _json(DATA / "state/checkpoint.json", {})

def has_new_data():
    done = _checkpoint()
    return any(f.stat().st_size > done.get(f.relative_to(DATA).as_posix(), 0) for f in DATA.glob("raw/*/*.jsonl"))

def extract(run_name):
    done, lines = _checkpoint(), []
    offsets = dict(done)
    for f in sorted(DATA.glob("raw/*/*.jsonl")):
        key = f.relative_to(DATA).as_posix()
        with open(f, "rb") as h:
            h.seek(done.get(key, 0))
            chunk = h.read()
        end = chunk.rfind(b"\n") + 1          # leave a half-written last line for next time
        offsets[key] = done.get(key, 0) + end
        lines += chunk[:end].decode("utf-8", "replace").splitlines()
    path = DATA / f"staging/{run_name}.json"
    _write(path, {"lines": lines, "offsets": offsets})
    return str(path)

def validate(path):
    batch, good, bad = _json(Path(path), None), [], []
    for line in batch["lines"]:
        try:
            e = json.loads(line)
            if not all(e.get(k) for k in REQUIRED): raise ValueError
            datetime.fromisoformat(e["event_timestamp"].replace("Z", "+00:00"))
            good.append(e)
        except (ValueError, TypeError, AttributeError): bad.append(line)
    if bad: _write(DATA / f"rejected/{Path(path).stem}.json", bad)
    batch.update(events=good, lines=[]); _write(Path(path), batch)
    return path

def dedupe(path):
    batch = _json(Path(path), None)
    store = DATA / "processed/events.jsonl"
    seen = set()
    if store.exists():
        with open(store) as h: seen = {json.loads(l)["event_id"] for l in h if l.strip()}
    unique = []
    for e in batch["events"]:
        if e["event_id"] not in seen: unique.append(e); seen.add(e["event_id"])
    batch["events"] = unique; _write(Path(path), batch)
    return path

def commit(path):
    dedupe(path)  # protects against a retry after a partly finished commit
    batch = _json(Path(path), None)
    store = DATA / "processed/events.jsonl"; store.parent.mkdir(parents=True, exist_ok=True)
    old = store.read_text() if store.exists() else ""
    tmp = store.with_suffix(".tmp")
    tmp.write_text(old + "".join(json.dumps(e) + "\n" for e in batch["events"])); os.replace(tmp, store)
    _write(DATA / "state/checkpoint.json", batch["offsets"])
    return len(batch["events"])
