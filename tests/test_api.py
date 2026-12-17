import os, sys, tempfile, subprocess
B = os.path.join(os.path.dirname(__file__), "..", "backend"); sys.path.insert(0, B)
os.environ["DATABASE_URL"] = "sqlite:///" + tempfile.mktemp()
subprocess.run([sys.executable, "seed.py"], cwd=B, check=True)
from fastapi.testclient import TestClient
from app.main import app
from app.db import Session, Outbox
c = TestClient(app)

def test_shopping_flow():
    who = {"email": "a@b.com", "password": "password123"}
    assert c.post("/api/register", json=who | {"name": "A"}).status_code == 201
    assert c.post("/api/register", json=who | {"name": "A"}).status_code == 409
    h = {"Authorization": "Bearer " + c.post("/api/login", json=who).json()["token"]}
    assert len(c.get("/api/products").json()) == 51
    stock = lambda: c.get("/api/products/1").json()["stock"]
    before = stock()
    c.put("/api/cart", json={"product_id": 1, "quantity": 2}, headers=h)
    assert c.post("/api/checkout", json={"simulate_failure": True}, headers=h).json()["status"] == "PAYMENT_FAILED"
    assert stock() == before
    oid = c.post("/api/checkout", json={}, headers=h).json()["order_id"]
    assert stock() == before - 2
    assert c.post(f"/api/orders/{oid}/cancel", headers=h).status_code == 200
    assert stock() == before
    assert c.post(f"/api/orders/{oid}/cancel", headers=h).status_code == 409
    assert c.post("/api/products/1/reviews", json={"rating": 5}, headers=h).status_code == 201
    assert c.delete("/api/admin/products/1", headers=h).status_code == 403
    with Session() as s:
        assert {o.topic for o in s.query(Outbox)} == {f"{t}_events" for t in ["user","product","cart","order","payment","review"]}
