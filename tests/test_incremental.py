import os, sys, json
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "airflow"))
from include.etl import incremental as inc

def test_incremental(tmp_path, monkeypatch):
    monkeypatch.setattr(inc, "DATA", tmp_path)
    f = tmp_path / "raw/order_events/d.jsonl"; f.parent.mkdir(parents=True)
    ev = lambda i: json.dumps({"event_id": i, "event_type": "X", "event_timestamp": "2026-12-16T10:00:00+00:00"}) + "\n"
    f.write_text(ev("1") + ev("1") + "junk\n" + '{"event_id":')
    run = lambda n: inc.commit(inc.dedupe(inc.validate(inc.extract(n))))
    assert run("a") == 1
    with open(f, "a") as h: h.write('"2","event_type":"X","event_timestamp":"2026-12-16T10:01:00Z"}\n' + ev("1"))
    assert run("b") == 1          # completed line is picked up, repeat is ignored
    assert run("c") == 0 and not inc.has_new_data()
