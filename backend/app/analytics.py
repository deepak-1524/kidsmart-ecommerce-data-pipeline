"""Admin analytics: reads the REAL ETL output files and the REAL status of Kafka and Airflow."""
import os, json, time
from datetime import datetime, timezone
from pathlib import Path
import httpx, pandas as pd
from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import FileResponse

DATA = Path(os.getenv("KIDSMART_DATA", Path(__file__).resolve().parents[2] / "airflow/include/data"))
OUT = lambda: DATA / "output"
TOPICS = [f"{t}_events" for t in ["user", "product", "cart", "order", "payment", "review"]]
GROUP = "kidsmart-raw-writer"
DAG_ID = "kidsmart_ecommerce_etl"
FILES = {f"{n}.csv" for n in ["cleaned_orders", "cleaned_customers", "cleaned_products", "sales_summary", "daily_sales", "monthly_sales",
         "category_sales", "product_performance", "payment_summary", "inventory_summary", "rejected_orders"]} | {"kidsmart_analytics_report.xlsx"}

def _csv(name):
    p = OUT() / name
    return pd.read_csv(p) if p.exists() and p.stat().st_size > 1 else pd.DataFrame()
def _records(df): return json.loads(df.to_json(orient="records"))

def build_analytics(start="", end=""):
    """Everything is recalculated from cleaned_orders.csv so the date filter is exact."""
    orders = _csv("cleaned_orders.csv")
    if orders.empty: return {"ready": False, "message": "No ETL output yet. Place an order and run the Airflow DAG."}
    if start: orders = orders[orders.date >= start]
    if end: orders = orders[orders.date <= end]
    sold = orders[orders.status != "CANCELLED"]
    def group(by):
        return _records(sold.groupby(by, as_index=False).agg(orders=("order_id", "nunique"), units=("quantity", "sum"), revenue=("amount", "sum")))
    n, revenue = int(sold.order_id.nunique()), round(float(sold.amount.sum()), 2)
    prod, pay, inv, cust = _csv("cleaned_products.csv"), _csv("payment_summary.csv"), _csv("inventory_summary.csv"), _csv("cleaned_customers.csv")
    top = sold.groupby("product_name", as_index=False).agg(units=("quantity", "sum"), revenue=("amount", "sum")).sort_values("units", ascending=False).head(10)
    by_order = orders.drop_duplicates("order_id").status.value_counts()
    return {"ready": True, "start": start, "end": end,
        "totals": {"revenue": revenue, "orders": n, "customers_with_orders": int(sold.customer_id.nunique()), "registered_customers": len(cust),
                   "products": len(prod), "average_order_value": round(revenue / n, 2) if n else 0},
        "top_products": _records(top), "category_sales": group("category"), "daily_revenue": group("date"), "monthly_revenue": group("month"),
        "order_status": {k: int(v) for k, v in by_order.items()}, "payments": _records(pay),
        "inventory": {"low_stock": int(inv.low_stock.sum()) if "low_stock" in inv else 0, "items": _records(inv.head(15)) if not inv.empty else []}}

def kafka_status(servers=None):
    servers = servers or os.getenv("KAFKA_SERVERS", "localhost:9092")
    try:
        from kafka import KafkaConsumer, KafkaAdminClient, TopicPartition
        c = KafkaConsumer(bootstrap_servers=servers, request_timeout_ms=4000, api_version_auto_timeout_ms=3000)
        try:
            topics, committed = {}, {}
            try:
                a = KafkaAdminClient(bootstrap_servers=servers, request_timeout_ms=4000)
                committed = a.list_consumer_group_offsets(GROUP); a.close()
            except Exception: pass
            for t in TOPICS:
                parts = c.partitions_for_topic(t)
                if not parts: topics[t] = {"exists": False}; continue
                tps = [TopicPartition(t, p) for p in parts]
                msgs = sum(c.end_offsets(tps).values()) - sum(c.beginning_offsets(tps).values())
                done = sum(committed[tp].offset for tp in tps if tp in committed)
                end = sum(c.end_offsets(tps).values())
                topics[t] = {"exists": True, "partitions": len(parts), "messages": msgs, "lag": max(end - done, 0) if committed else None}
        finally: c.close()
        lag = [v["lag"] for v in topics.values() if v.get("lag") is not None]
        return {"connected": True, "servers": servers, "topics": topics,
                "consumer": {"group": GROUP, "state": "has committed offsets" if lag else "no committed offsets (consumer never ran)", "total_lag": sum(lag) if lag else None}}
    except Exception as ex:
        return {"connected": False, "servers": servers, "error": f"{type(ex).__name__}: {ex}"[:200], "topics": {}, "consumer": None}

def airflow_status(base=None):
    base = (base or os.getenv("AIRFLOW_URL", "http://localhost:8081")).rstrip("/")
    try:
        with httpx.Client(timeout=5) as h:
            tok = h.post(f"{base}/auth/token", json={"username": os.getenv("AIRFLOW_USER", "admin"), "password": os.getenv("AIRFLOW_PASSWORD", "admin")})
            headers = {"Authorization": f"Bearer {tok.json()['access_token']}"} if tok.status_code < 300 else {}
            dag = h.get(f"{base}/api/v2/dags/{DAG_ID}", headers=headers)
            if dag.status_code >= 300: return {"reachable": True, "error": f"Airflow answered {dag.status_code} for the DAG (login or DAG missing)", "url": base}
            runs = h.get(f"{base}/api/v2/dags/{DAG_ID}/dagRuns", params={"order_by": "-start_date", "limit": 20}, headers=headers).json().get("dag_runs", [])
        d = dag.json(); ok = next((r for r in runs if r["state"] == "success"), None)
        return {"reachable": True, "url": base, "is_paused": d.get("is_paused"), "schedule": d.get("timetable_summary") or d.get("timetable_description"),
                "next_run": d.get("next_dagrun_run_after"), "last_run_state": runs[0]["state"] if runs else None,
                "last_success": ok and ok.get("end_date"), "recent": [{"run_id": r["dag_run_id"], "state": r["state"], "end": r.get("end_date")} for r in runs[:5]]}
    except Exception as ex:
        return {"reachable": False, "url": base, "error": f"{type(ex).__name__}: {ex}"[:200]}

def file_status():
    o, res = OUT(), {}
    def newest(pattern):
        fs = sorted(o.glob(pattern), key=lambda f: f.stat().st_mtime) if o.exists() else []
        return fs[-1] if fs else None
    for key, f in {"last_csv": newest("*.csv"), "last_excel": newest("*.xlsx")}.items():
        res[key] = {"name": f.name, "modified": datetime.fromtimestamp(f.stat().st_mtime, timezone.utc).isoformat()} if f else None
    cp = DATA / "state/checkpoint.json"
    res["checkpoint_updated"] = datetime.fromtimestamp(cp.stat().st_mtime, timezone.utc).isoformat() if cp.exists() else None
    raw = list(DATA.glob("raw/*/*.jsonl"))
    res["raw_files"] = len(raw); res["raw_events"] = sum(sum(1 for l in open(f, "rb") if l.strip()) for f in raw)
    return res

def make_router(admin_dep):
    r = APIRouter(prefix="/api/admin")
    @r.get("/analytics")
    def analytics(start: str = "", end: str = "", a=Depends(admin_dep)): return build_analytics(start, end)
    @r.get("/status")
    def status(a=Depends(admin_dep)): return {"kafka": kafka_status(), "airflow": airflow_status(), "files": file_status()}
    @r.get("/downloads")
    def downloads(a=Depends(admin_dep)): return sorted(f for f in FILES if (OUT() / f).exists())
    @r.get("/download/{name}")
    def download(name: str, a=Depends(admin_dep)):
        if name not in FILES or not (OUT() / name).exists(): raise HTTPException(404, "File not found")
        return FileResponse(OUT() / name, filename=name)
    return r
