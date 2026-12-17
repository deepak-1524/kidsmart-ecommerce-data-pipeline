import os, sys, json, pytest
R = os.path.join(os.path.dirname(__file__), "..")
sys.path[:0] = [os.path.join(R, "airflow"), os.path.join(R, "scripts")]
import pandas as pd
from include.etl import incremental as inc, reports
from generate_test_events import generate, write

def run(n): return inc.commit(inc.dedupe(inc.validate(inc.extract(n))))

def test_etl_matches_independent_ground_truth(tmp_path, monkeypatch):
    monkeypatch.setattr(inc, "DATA", tmp_path)
    events, exp = generate(orders=60, seed=7, bad=True); write(events, tmp_path / "raw")
    run("a"); reports.generate(); reports.check()
    s = pd.read_csv(tmp_path / "output/sales_summary.csv").iloc[0]
    assert (round(s.total_revenue, 2), s.total_orders, s.cancelled_orders, s.total_customers) == (exp["revenue"], exp["orders"], exp["cancelled"], exp["customers"])
    assert len(pd.read_csv(tmp_path / "output/rejected_orders.csv")) == 2          # negative quantity and non-numeric price
    assert pd.read_csv(tmp_path / "output/daily_sales.csv").revenue.sum().round(2) == exp["revenue"]
    assert pd.read_csv(tmp_path / "output/category_sales.csv").revenue.sum().round(2) == exp["revenue"]
    ids = [json.loads(l)["event_id"] for l in (tmp_path / "processed/events.jsonl").read_text().splitlines()]
    assert len(ids) == len(set(ids))                                                 # the repeated event was stored once

def test_late_events_and_rerun(tmp_path, monkeypatch):
    monkeypatch.setattr(inc, "DATA", tmp_path)
    first, e1 = generate(10, seed=1); write(first, tmp_path / "raw"); run("a"); reports.generate()
    late, e2 = generate(10, seed=2); write(late, tmp_path / "raw"); run("b"); reports.generate()   # arrives later, dated in the past
    s = pd.read_csv(tmp_path / "output/sales_summary.csv").iloc[0]
    assert round(s.total_revenue, 2) == round(e1["revenue"] + e2["revenue"], 2)
    assert run("c") == 0; reports.generate(); assert pd.read_csv(tmp_path / "output/sales_summary.csv").iloc[0].total_revenue == s.total_revenue

def test_crash_after_store_write_before_checkpoint(tmp_path, monkeypatch):
    """Simulates the task dying half-way through commit; the Airflow retry must not double count."""
    monkeypatch.setattr(inc, "DATA", tmp_path)
    ev, exp = generate(10, seed=3); write(ev, tmp_path / "raw")
    path = inc.dedupe(inc.validate(inc.extract("r1")))
    real = inc._write
    def boom(p, obj):
        if p.name == "checkpoint.json": raise RuntimeError("worker killed")
        real(p, obj)
    monkeypatch.setattr(inc, "_write", boom)
    with pytest.raises(RuntimeError): inc.commit(path)
    monkeypatch.setattr(inc, "_write", real)
    inc.commit(path)                                                                   # the retry
    reports.generate(); assert pd.read_csv(tmp_path / "output/sales_summary.csv").iloc[0].total_revenue.round(2) == exp["revenue"]
    assert run("r2") == 0

def test_half_written_line_is_not_lost(tmp_path, monkeypatch):
    monkeypatch.setattr(inc, "DATA", tmp_path)
    f = tmp_path / "raw/order_events/x.jsonl"; f.parent.mkdir(parents=True)
    f.write_text('{"event_id": "1", "event_type": "X", "event_timestamp": "2026-12-16T10:00:00Z"}\n{"event_id": "2", "event_ty')
    assert run("a") == 1
    with open(f, "a") as h: h.write('pe": "X", "event_timestamp": "2026-12-16T10:00:00Z"}\n')
    assert run("b") == 1
