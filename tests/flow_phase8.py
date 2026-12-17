"""Real flow: website API -> outbox -> (stand-in Kafka) -> raw files -> incremental ETL -> reports -> analytics API."""
import os, sys, json, tempfile, subprocess
from types import SimpleNamespace as NS
from unittest.mock import MagicMock
R = os.path.join(os.path.dirname(__file__), "..")
sys.path[:0] = [os.path.join(R, "backend"), os.path.join(R, "consumer"), os.path.join(R, "airflow")]
os.environ["DATABASE_URL"] = "sqlite:///" + tempfile.mktemp()
DATA = tempfile.mkdtemp(); os.environ["KIDSMART_DATA"] = DATA
subprocess.run([sys.executable, "seed.py"], cwd=os.path.join(R, "backend"), check=True, env=os.environ | {"ADMIN_PASSWORD": "adminpass1"})
from pathlib import Path
from fastapi.testclient import TestClient
from app.main import app
from app.db import Session
import app.analytics as an
from include.etl import incremental as inc, reports
from publisher import publish_pending, write_snapshot
from consumer import handle
c = TestClient(app)
for m in (an, inc): m.DATA = Path(DATA)

def hdr(email, pw="password123"):
    return {"Authorization": "Bearer " + c.post("/api/login", json={"email": email, "password": pw}).json()["token"]}

def pipeline():
    """Publisher + consumer + one Airflow run, with an in-memory Kafka."""
    topic_msgs = []
    prod = MagicMock(); prod.send.side_effect = lambda t, key, value: (topic_msgs.append(NS(topic=t, offset=len(topic_msgs), value=value)), MagicMock())[1]
    publish_pending(prod); write_snapshot()
    handle(MagicMock(), {"p": topic_msgs}, Path(DATA) / "raw")
    if inc.has_new_data(): inc.commit(inc.dedupe(inc.validate(inc.extract("run1"))))
    reports.generate(); reports.check()

def test_everything():
    me = {"email": "kid@x.com", "password": "password123"}
    c.post("/api/register", json=me | {"name": "Kid"}); h = hdr(me["email"])
    assert c.get("/api/admin/analytics", headers=h).status_code == 403
    assert c.put("/api/me", json={"name": "Kid Two"}, headers=h).json()["name"] == "Kid Two"
    c.put("/api/wishlist/3", headers=h); c.put("/api/wishlist/3", headers=h)
    assert c.get("/api/wishlist", headers=h).json() == [3]
    c.put("/api/cart", json={"product_id": 1, "quantity": 2}, headers=h); c.put("/api/cart", json={"product_id": 2, "quantity": 1}, headers=h)
    price = lambda i: c.get(f"/api/products/{i}").json()["final_price"]
    expected = round(2 * price(1) + price(2), 2)
    oid = c.post("/api/checkout", json={}, headers=h).json()["order_id"]
    assert [t["done"] for t in c.get(f"/api/orders/{oid}", headers=h).json()["tracking"]] == [True, False, False]
    c.put("/api/cart", json={"product_id": 4, "quantity": 1}, headers=h)
    cancel_id = c.post("/api/checkout", json={}, headers=h).json()["order_id"]; c.post(f"/api/orders/{cancel_id}/cancel", headers=h)
    c.put("/api/cart", json={"product_id": 5, "quantity": 1}, headers=h); c.post("/api/checkout", json={"simulate_failure": True}, headers=h)

    a = hdr("admin@kidsmart.local", "adminpass1")
    assert c.get("/api/admin/analytics", headers=a).json()["ready"] is False      # honest before the ETL has run
    pipeline()
    t = c.get("/api/admin/analytics", headers=a).json()["totals"]
    assert t["revenue"] == expected and t["orders"] == 1 and t["registered_customers"] == 1
    again = c.get("/api/admin/analytics", headers=a).json(); pipeline()           # repeated run must not double count
    assert c.get("/api/admin/analytics", headers=a).json()["totals"] == again["totals"]
    assert c.get("/api/admin/analytics", params={"start": "2099-01-01"}, headers=a).json()["totals"]["revenue"] == 0
    assert set(c.get("/api/admin/analytics", headers=a).json()["order_status"]) == {"PLACED", "CANCELLED"}
    assert c.get("/api/admin/download/kidsmart_analytics_report.xlsx", headers=a).status_code == 200
    assert c.get("/api/admin/download/..%2Fstate%2Fcheckpoint.json", headers=a).status_code == 404

    # other admin features
    assert c.put("/api/admin/products/1", json={"price": 500, "stock": 7}, headers=a).json()["stock"] == 7
    assert c.get("/api/admin/customers", headers=a).json()[0]["orders"] == 3
    assert len(c.get("/api/admin/payments", headers=a).json()) == 3
    assert c.post("/api/admin/categories", json={"name": "Zzz"}, headers=a).status_code == 201

def test_status_reports_real_failures():
    k = an.kafka_status("localhost:1"); assert k["connected"] is False and k["error"]
    af = an.airflow_status("http://localhost:1"); assert af["reachable"] is False
