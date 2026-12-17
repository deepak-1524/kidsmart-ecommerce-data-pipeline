"""Phase 9: runs the whole shopping -> Kafka -> Airflow -> reports -> dashboard scenario against the RUNNING system.
Each step prints PASS, FAIL or SKIP. Run from the project folder in the Ubuntu terminal:
    python scripts/check_system.py --admin-password YOUR_ADMIN_PASSWORD
Options: --skip-kafka, --skip-raw, --skip-airflow, --run-etl-locally (runs the ETL code directly when Airflow is not used)."""
import argparse, json, os, sys, time, uuid
from pathlib import Path
import httpx

ROOT = Path(__file__).resolve().parents[1]
ap = argparse.ArgumentParser()
ap.add_argument("--api", default="http://localhost:8000"); ap.add_argument("--admin-email", default="admin@kidsmart.local")
ap.add_argument("--admin-password", default=os.getenv("ADMIN_PASSWORD", "")); ap.add_argument("--kafka", default=os.getenv("KAFKA_SERVERS", "localhost:9092"))
ap.add_argument("--airflow", default=os.getenv("AIRFLOW_URL", "http://localhost:8081")); ap.add_argument("--airflow-user", default=os.getenv("AIRFLOW_USER", "admin"))
ap.add_argument("--airflow-password", default=os.getenv("AIRFLOW_PASSWORD", "admin")); ap.add_argument("--data", default=str(ROOT / "airflow/include/data"))
ap.add_argument("--skip-kafka", action="store_true"); ap.add_argument("--skip-raw", action="store_true"); ap.add_argument("--skip-airflow", action="store_true"); ap.add_argument("--run-etl-locally", action="store_true")
ap.add_argument("--wait", type=int, default=90, help="seconds to wait for each asynchronous step")
A = ap.parse_args(); DATA = Path(A.data); results = []

def step(name, fn, skip=False):
    if skip: print(f"SKIP  {name}"); results.append("SKIP"); return None
    try: out = fn(); print(f"PASS  {name}" + (f"  ({out})" if isinstance(out, str) else "")); results.append("PASS"); return out
    except Exception as ex: print(f"FAIL  {name}: {type(ex).__name__}: {ex}"); results.append("FAIL"); return None

def wait_for(fn, what):
    end = time.time() + A.wait
    while time.time() < end:
        r = fn()
        if r: return r
        time.sleep(3)
    raise TimeoutError(f"not seen within {A.wait}s: {what}")

h = httpx.Client(base_url=A.api, timeout=15)
def ok(r): r.raise_for_status(); return r.json()
def login(email, pw): return {"Authorization": "Bearer " + ok(h.post("/api/login", json={"email": email, "password": pw}))["token"]}
S = {}

def s_api(): ok(h.get("/api/products")); return "API answers"
def s_register():
    S["email"] = f"check{uuid.uuid4().hex[:8]}@example.com"
    ok(h.post("/api/register", json={"name": "Check Customer", "email": S["email"], "password": "password123"})); S["h"] = login(S["email"], "password123")
def s_admin():
    if not A.admin_password: raise ValueError("give --admin-password")
    S["a"] = login(A.admin_email, A.admin_password); S["before"] = ok(h.get("/api/admin/analytics", headers=S["a"]))
def s_cart():
    prods = [p for p in ok(h.get("/api/products")) if p["stock"] > 5][:2]; assert len(prods) == 2
    for p in prods: ok(h.put("/api/cart", json={"product_id": p["id"], "quantity": 2}, headers=S["h"]))
    S["expected"] = round(sum(2 * p["final_price"] for p in prods), 2); S["stock"] = {p["id"]: p["stock"] for p in prods}
    assert len(ok(h.get("/api/cart", headers=S["h"]))) == 2
def s_order():
    r = ok(h.post("/api/checkout", json={}, headers=S["h"])); S["oid"] = r["order_id"]; assert r["status"] == "PLACED" and r["total"] == S["expected"]
    for pid, st in S["stock"].items(): assert ok(h.get(f"/api/products/{pid}"))["stock"] == st - 2
    return f"order {S['oid']}, total {S['expected']}"
def s_kafka():
    from kafka import KafkaConsumer
    def find():
        c = KafkaConsumer("order_events", bootstrap_servers=A.kafka, auto_offset_reset="earliest", consumer_timeout_ms=4000, group_id=None)
        try:
            for m in c:
                e = json.loads(m.value)
                if e.get("order_id") == S["oid"] and e["event_type"] == "ORDER_CREATED": return e
        finally: c.close()
    e = wait_for(find, "ORDER_CREATED in Kafka (is publisher.py running?)"); return f"event {e['event_id']}"
def s_raw():
    def find():
        for f in DATA.glob("raw/order_events/*.jsonl"):
            for l in f.read_text(encoding="utf-8").splitlines():
                if l.strip() and json.loads(l).get("order_id") == S["oid"]: return f.name
    return wait_for(find, "event in raw files (is consumer.py running?)")
def s_airflow():
    with httpx.Client(base_url=A.airflow.rstrip("/"), timeout=15) as af:
        t = af.post("/auth/token", json={"username": A.airflow_user, "password": A.airflow_password}); t.raise_for_status()
        hd = {"Authorization": "Bearer " + t.json()["access_token"]}; dag = "/api/v2/dags/kidsmart_ecommerce_etl"
        af.patch(dag, json={"is_paused": False}, headers=hd).raise_for_status()
        run = af.post(dag + "/dagRuns", json={"logical_date": None}, headers=hd); run.raise_for_status(); rid = run.json()["dag_run_id"]
        def done():
            st = af.get(f"{dag}/dagRuns/{rid}", headers=hd).json()["state"]
            if st == "failed": raise RuntimeError("DAG run failed: open the run in the Airflow UI and read the task logs")
            return st == "success"
        wait_for(done, "DAG run to finish"); return rid
def s_etl_local():
    sys.path.insert(0, str(ROOT / "airflow")); from include.etl import incremental as inc, reports
    inc.DATA = DATA; inc.commit(inc.dedupe(inc.validate(inc.extract("check_" + uuid.uuid4().hex[:6])))); reports.generate(); reports.check()
def s_outputs():
    import pandas as pd
    o = DATA / "output"; names = ["cleaned_orders", "cleaned_customers", "cleaned_products", "sales_summary", "daily_sales", "monthly_sales", "category_sales", "product_performance", "payment_summary", "inventory_summary"]
    missing = [n for n in names if not (o / f"{n}.csv").exists()]; assert not missing, f"missing {missing}"
    sheets = pd.ExcelFile(o / "kidsmart_analytics_report.xlsx").sheet_names; assert len(sheets) == 9, sheets
    mine = pd.read_csv(o / "cleaned_orders.csv"); mine = mine[mine.order_id == S["oid"]]
    assert round(mine.amount.sum(), 2) == S["expected"], f"order amount in CSV is {mine.amount.sum()}, expected {S['expected']}"
def s_dashboard():
    now = ok(h.get("/api/admin/analytics", headers=S["a"])); assert now["ready"]
    before = S["before"]["totals"] if S["before"].get("ready") else {"revenue": 0, "orders": 0}
    d_rev, d_ord = round(now["totals"]["revenue"] - before["revenue"], 2), now["totals"]["orders"] - before["orders"]
    assert (d_rev, d_ord) == (S["expected"], 1), f"dashboard changed by revenue {d_rev}, orders {d_ord}; expected {S['expected']} and 1"
    assert h.get("/api/admin/download/kidsmart_analytics_report.xlsx", headers=S["a"]).status_code == 200
    return f"revenue +{d_rev}, orders +{d_ord}"

step("1  API is running", s_api); step("2  Register and log in a new customer", s_register); step("3  Admin login, read dashboard before", s_admin)
step("4  Browse products and fill cart", s_cart); step("5  Place and pay for order, stock reduced", s_order)
step("6  Event visible in Kafka (order_events)", s_kafka, A.skip_kafka); step("7  Consumer saved event to raw files", s_raw, A.skip_raw)
step("8  Airflow DAG run succeeds", s_airflow, A.skip_airflow or A.run_etl_locally); step("8b ETL run locally (no Airflow)", s_etl_local, not A.run_etl_locally)
step("9  CSV and Excel correct for this order", s_outputs); step("10 Dashboard revenue and orders increased correctly", s_dashboard)
print(f"\n{results.count('PASS')} passed, {results.count('FAIL')} failed, {results.count('SKIP')} skipped"); sys.exit(1 if "FAIL" in results else 0)
