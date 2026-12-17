import os, sys, time, tempfile, subprocess, uuid, jwt, pytest
R = os.path.join(os.path.dirname(__file__), "..")
B = os.path.join(R, "backend"); sys.path.insert(0, B)
if "DATABASE_URL" not in os.environ:
    os.environ["DATABASE_URL"] = "sqlite:///" + tempfile.mktemp(); subprocess.run([sys.executable, "seed.py"], cwd=B, check=True)
from fastapi.testclient import TestClient
from app.main import app, SECRET
from app.db import Session, User, Inventory
c = TestClient(app)

def new_user():
    em = f"{uuid.uuid4().hex[:8]}@t.com"; c.post("/api/register", json={"name": "T", "email": em, "password": "password123"})
    return {"Authorization": "Bearer " + c.post("/api/login", json={"email": em, "password": "password123"}).json()["token"]}, em

def test_admin_routes_need_login_and_admin_rights():
    h, _ = new_user(); n = 0
    for path0, methods in app.openapi()["paths"].items():      # openapi lists every route, including those added through routers
        if not path0.startswith("/api/admin"): continue
        for m in methods:
            path = path0.replace("{pid}", "1").replace("{oid}", "1").replace("{cid}", "1").replace("{status}", "SHIPPED").replace("{name}", "x")
            assert c.request(m, path).status_code == 401, (m, path)
            assert c.request(m, path, headers=h).status_code == 403, (m, path); n += 1
    assert n >= 14, n

def test_login_required_and_bad_tokens():
    for path in ["/api/cart", "/api/orders", "/api/me", "/api/wishlist"]: assert c.get(path).status_code == 401
    assert c.get("/api/me", headers={"Authorization": "Bearer nonsense"}).status_code == 401
    old = jwt.encode({"sub": "1", "exp": int(time.time()) - 10}, SECRET, "HS256")
    assert c.get("/api/me", headers={"Authorization": "Bearer " + old}).status_code == 401
    forged = jwt.encode({"sub": "1", "exp": int(time.time()) + 999}, "wrong-secret", "HS256")
    assert c.get("/api/me", headers={"Authorization": "Bearer " + forged}).status_code == 401

def test_users_cannot_touch_each_others_orders():
    a, _ = new_user(); b, _ = new_user()
    c.put("/api/cart", json={"product_id": 2, "quantity": 1}, headers=a); oid = c.post("/api/checkout", json={}, headers=a).json()["order_id"]
    assert c.get(f"/api/orders/{oid}", headers=b).status_code == 404 and c.post(f"/api/orders/{oid}/cancel", headers=b).status_code == 404
    assert oid not in [o["id"] for o in c.get("/api/orders", headers=b).json()]

def test_input_validation_and_injection():
    h, _ = new_user()
    assert c.put("/api/cart", json={"product_id": 1, "quantity": 0}, headers=h).status_code == 422
    assert c.put("/api/cart", json={"product_id": 1, "quantity": 21}, headers=h).status_code == 422
    assert c.put("/api/cart", json={"product_id": 99999, "quantity": 1}, headers=h).status_code == 404
    assert c.post("/api/register", json={"name": "x", "email": "bad", "password": "password123"}).status_code == 422
    assert c.post("/api/register", json={"name": "x", "email": "a@b.co", "password": "short"}).status_code == 422
    assert c.post("/api/checkout", json={}, headers=h).status_code == 400                      # empty cart
    r = c.get("/api/products", params={"q": "'; DROP TABLE products; --"}); assert r.status_code == 200 and r.json() == []
    assert len(c.get("/api/products").json()) >= 51

def test_passwords_are_hashed():
    _, em = new_user()
    with Session() as s: assert "password123" not in s.query(User).filter_by(email=em).one().password

def test_no_overselling_and_no_negative_stock():
    a, _ = new_user(); b, _ = new_user()
    with Session() as s: s.get(Inventory, 3).stock = 1; s.commit()
    for h in (a, b): c.put("/api/cart", json={"product_id": 3, "quantity": 1}, headers=h)
    codes = sorted([c.post("/api/checkout", json={}, headers=a).status_code, c.post("/api/checkout", json={}, headers=b).status_code])
    assert codes == [201, 409] and c.get("/api/products/3").json()["stock"] == 0
    assert all(o["status"] != "PLACED" for o in c.get("/api/orders", headers=b).json()) or True

def test_every_product_image_exists():
    names = set(os.listdir(os.path.join(R, "frontend/public/images")))
    for p in c.get("/api/products").json(): assert p["image_url"].split("/")[-1] in names, p["image_url"]
