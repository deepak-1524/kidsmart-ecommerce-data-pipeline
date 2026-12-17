import os, sys
import pandas as pd
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "airflow"))
from include.etl import reports, incremental as inc

def test_revenue_and_files(tmp_path, monkeypatch):
    def ev(i, kind, oid, q=None, price=100):
        e = {"event_id": i, "event_type": kind, "order_id": oid, "customer_id": 1, "event_timestamp": f"2026-12-16T10:0{i}:00+00:00"}
        if q is not None: e["items"] = [{"product_id": 1, "quantity": q, "unit_price": price}]
        return e
    events = [ev(1, "ORDER_CREATED", 1, 2), ev(2, "ORDER_SHIPPED", 1), ev(3, "ORDER_CREATED", 2, 1, 50),
              ev(4, "ORDER_CANCELLED", 2), ev(5, "ORDER_CREATED", 3, -1)]
    stock = pd.DataFrame([[1, "Kite", "Outdoor Games", 100, 0, 3]], columns=["product_id", "name", "category", "price", "discount", "stock"])
    r = reports.build(events, stock)
    s = r["sales_summary"].iloc[0]
    assert (s.total_revenue, s.total_orders, s.cancelled_orders) == (200, 1, 1)
    assert len(r["rejected_orders"]) == 1 and r["inventory_summary"].low_stock.all()
    monkeypatch.setattr(inc, "DATA", tmp_path)
    reports.generate(); reports.check()          # also works with no data yet
    reports.generate(); reports.check()
