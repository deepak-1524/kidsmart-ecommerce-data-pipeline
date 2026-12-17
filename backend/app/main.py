import os, hashlib, hmac, secrets, time, jwt
from fastapi import FastAPI, Depends, HTTPException as Err, Header
from pydantic import BaseModel, Field
from sqlalchemy import select, update, func
from .db import *
from .analytics import make_router

SECRET = os.getenv("JWT_SECRET") or secrets.token_hex(32)
app = FastAPI(title="KidSmart API")
Base.metadata.create_all(engine)

def db():
    with Session() as s: yield s
def hashpw(p, salt=None):
    salt = salt or secrets.token_hex(16)
    return salt + "$" + hashlib.scrypt(p.encode(), salt=salt.encode(), n=2**14, r=8, p=1).hex()
def user(authorization: str = Header(""), s=Depends(db)):
    try: uid = int(jwt.decode(authorization.removeprefix("Bearer "), SECRET, algorithms=["HS256"])["sub"])
    except Exception: raise Err(401, "Please log in")
    return s.get(User, uid) or _fail(401, "Unknown user")
def admin(u=Depends(user)):
    return u if u.is_admin else _fail(403, "Admins only")
def _fail(code, msg): raise Err(code, msg)
app.include_router(make_router(admin))
def row(o): return {c.name: getattr(o, c.name) for c in o.__table__.columns}
def price(p): return round(p.price * (100 - p.discount) / 100, 2)
def show(s, p): return row(p) | {"final_price": price(p), "stock": s.get(Inventory, p.id).stock, "category": s.get(Category, p.category_id).name}
def live(s, pid):
    p = s.get(Product, pid)
    return p if p and p.active else _fail(404, "Product not found")

class Register(BaseModel): name: str; email: str = Field(pattern=r".+@.+\..+"); password: str = Field(min_length=8)
class Login(BaseModel): email: str; password: str
class Item(BaseModel): product_id: int; quantity: int = Field(gt=0, le=20)
class Pay(BaseModel): simulate_failure: bool = False
class Rev(BaseModel): rating: int = Field(ge=1, le=5); comment: str = ""
class NewProduct(BaseModel):
    name: str; category_id: int; price: float = Field(gt=0); stock: int = Field(ge=0); discount: int = Field(0, ge=0, le=90)
    subcategory: str = ""; description: str = ""; brand: str = ""; age_group: str = "3+"; image_url: str = ""

@app.post("/api/register", status_code=201)
def register(b: Register, s=Depends(db)):
    if s.scalar(select(User).where(User.email == b.email.lower())): _fail(409, "Email already registered")
    u = User(name=b.name, email=b.email.lower(), password=hashpw(b.password)); s.add(u); s.flush()
    emit(s, "user_events", "USER_REGISTERED", u.id); s.commit(); return {"id": u.id}
@app.post("/api/login")
def login(b: Login, s=Depends(db)):
    u = s.scalar(select(User).where(User.email == b.email.lower()))
    if not u or not hmac.compare_digest(hashpw(b.password, u.password.split("$")[0]), u.password): _fail(401, "Wrong email or password")
    emit(s, "user_events", "USER_LOGIN", u.id); s.commit()
    return {"token": jwt.encode({"sub": str(u.id), "exp": int(time.time()) + 28800}, SECRET, "HS256")}
@app.get("/api/me")
def me(u=Depends(user)): return {"id": u.id, "name": u.name, "email": u.email, "is_admin": u.is_admin}

@app.get("/api/products")
def products(q: str = "", category: str = "", min_price: float = 0, max_price: float = 1e9, sort: str = "name", s=Depends(db)):
    stmt = select(Product).join(Category).where(Product.active)
    if q: stmt = stmt.where(Product.name.ilike(f"%{q}%")); emit(s, "product_events", "PRODUCT_SEARCHED", query=q)
    if category: stmt = stmt.where(Category.name == category)
    out = [show(s, p) for p in s.scalars(stmt)]; s.commit()
    out = [p for p in out if min_price <= p["final_price"] <= max_price]
    key = {"price_asc": "final_price", "price_desc": "final_price", "rating": "rating"}.get(sort, "name")
    return sorted(out, key=lambda p: p[key], reverse=sort in ("price_desc", "rating"))
@app.get("/api/products/{pid}")
def product(pid: int, s=Depends(db)):
    p = live(s, pid); emit(s, "product_events", "PRODUCT_VIEWED", product_id=pid); s.commit(); return show(s, p)

def cart_of(s, u):
    c = s.scalar(select(Cart).where(Cart.user_id == u.id))
    if not c: c = Cart(user_id=u.id); s.add(c); s.flush()
    return c
def items(s, c): return list(s.scalars(select(CartItem).where(CartItem.cart_id == c.id)))
@app.get("/api/cart")
def cart(u=Depends(user), s=Depends(db)): return [row(i) for i in items(s, cart_of(s, u))]
@app.put("/api/cart")
def set_item(b: Item, u=Depends(user), s=Depends(db)):
    live(s, b.product_id); c = cart_of(s, u)
    i = next((i for i in items(s, c) if i.product_id == b.product_id), None)
    if i: i.quantity = b.quantity
    else: s.add(CartItem(cart_id=c.id, **b.model_dump()))
    emit(s, "cart_events", "CART_ITEM_SET", u.id, **b.model_dump()); s.commit(); return {"ok": True}
@app.delete("/api/cart/{pid}")
def remove(pid: int, u=Depends(user), s=Depends(db)):
    for i in items(s, cart_of(s, u)):
        if i.product_id == pid: s.delete(i); emit(s, "cart_events", "CART_ITEM_REMOVED", u.id, product_id=pid)
    s.commit(); return {"ok": True}

@app.post("/api/checkout", status_code=201)
def checkout(b: Pay, u=Depends(user), s=Depends(db)):
    cart_items = items(s, cart_of(s, u)) or _fail(400, "Cart is empty")
    lines = []
    for i in cart_items:
        p = live(s, i.product_id)
        lines.append(dict(product_id=p.id, product_name=p.name, category=s.get(Category, p.category_id).name, quantity=i.quantity, unit_price=price(p)))
    total = round(sum(l["quantity"] * l["unit_price"] for l in lines), 2)
    status = "FAILED" if b.simulate_failure else "SUCCESS"
    o = Order(user_id=u.id, total=total, status="PAYMENT_FAILED" if b.simulate_failure else "PLACED"); s.add(o); s.flush()
    for l in lines:
        s.add(OrderItem(order_id=o.id, product_id=l["product_id"], quantity=l["quantity"], unit_price=l["unit_price"]))
        if not b.simulate_failure:
            done = s.execute(update(Inventory).where(Inventory.product_id == l["product_id"], Inventory.stock >= l["quantity"]).values(stock=Inventory.stock - l["quantity"]))
            if not done.rowcount: _fail(409, "Not enough stock: " + l["product_name"])
    if not b.simulate_failure:
        for i in cart_items: s.delete(i)
    s.add(Payment(order_id=o.id, status=status, amount=total))
    emit(s, "order_events", "ORDER_PAYMENT_FAILED" if b.simulate_failure else "ORDER_CREATED", u.id, order_id=o.id, items=lines, total_amount=total, payment_status=status)
    emit(s, "payment_events", "PAYMENT_" + status, u.id, order_id=o.id, amount=total)
    s.commit(); return {"order_id": o.id, "status": o.status, "total": total}
@app.get("/api/orders")
def orders(u=Depends(user), s=Depends(db)): return [row(o) for o in s.scalars(select(Order).where(Order.user_id == u.id).order_by(Order.id.desc()))]

def cancel_order(s, o):
    if o.status not in ("PLACED", "SHIPPED"): _fail(409, "Order cannot be cancelled")
    for i in s.scalars(select(OrderItem).where(OrderItem.order_id == o.id)): s.get(Inventory, i.product_id).stock += i.quantity
    o.status = "CANCELLED"; emit(s, "order_events", "ORDER_CANCELLED", o.user_id, order_id=o.id, total_amount=o.total)
@app.post("/api/orders/{oid}/cancel")
def cancel(oid: int, u=Depends(user), s=Depends(db)):
    o = s.get(Order, oid, with_for_update=True)
    if not o or o.user_id != u.id: _fail(404, "Order not found")
    cancel_order(s, o); s.commit(); return {"status": o.status}
@app.post("/api/products/{pid}/reviews", status_code=201)
def review(pid: int, b: Rev, u=Depends(user), s=Depends(db)):
    p = live(s, pid)
    if s.scalar(select(Review).where(Review.user_id == u.id, Review.product_id == pid)): _fail(409, "Already reviewed")
    s.add(Review(user_id=u.id, product_id=pid, **b.model_dump())); s.flush()
    p.rating = round(s.scalar(select(func.avg(Review.rating)).where(Review.product_id == pid)), 1)
    emit(s, "review_events", "REVIEW_ADDED", u.id, product_id=pid, rating=b.rating); s.commit(); return {"ok": True}

@app.post("/api/admin/products", status_code=201)
def add_product(b: NewProduct, a=Depends(admin), s=Depends(db)):
    s.get(Category, b.category_id) or _fail(404, "Category not found")
    p = Product(**b.model_dump(exclude={"stock"})); s.add(p); s.flush(); s.add(Inventory(product_id=p.id, stock=b.stock)); s.commit(); return {"id": p.id}
@app.delete("/api/admin/products/{pid}")
def delete_product(pid: int, a=Depends(admin), s=Depends(db)):
    live(s, pid).active = False; s.commit(); return {"ok": True}
@app.put("/api/admin/orders/{oid}/{status}")
def set_status(oid: int, status: str, a=Depends(admin), s=Depends(db)):
    o = s.get(Order, oid, with_for_update=True) or _fail(404, "Order not found")
    if status == "CANCELLED": cancel_order(s, o)
    elif (o.status, status) in (("PLACED", "SHIPPED"), ("SHIPPED", "DELIVERED")):
        o.status = status; emit(s, "order_events", "ORDER_" + status, o.user_id, order_id=o.id)
    else: _fail(409, "Invalid status change")
    s.commit(); return {"status": o.status}

@app.get("/api/products/{pid}/reviews")
def reviews(pid: int, s=Depends(db)):
    return [{"rating": r.rating, "comment": r.comment} for r in s.scalars(select(Review).where(Review.product_id == pid))]
@app.get("/api/admin/orders")
def all_orders(a=Depends(admin), s=Depends(db)):
    return [row(o) for o in s.scalars(select(Order).order_by(Order.id.desc()))]

# ---- Added in the review: profile, wishlist, tracking, and the rest of the admin features ----
class Profile(BaseModel): name: str = Field(min_length=1)
class Edit(BaseModel):
    name: str | None = None; price: float | None = Field(None, gt=0); discount: int | None = Field(None, ge=0, le=90); description: str | None = None
    brand: str | None = None; age_group: str | None = None; subcategory: str | None = None; stock: int | None = Field(None, ge=0)
class NewCategory(BaseModel): name: str = Field(min_length=1)

@app.put("/api/me")
def edit_me(b: Profile, u=Depends(user), s=Depends(db)): u.name = b.name; s.commit(); return {"name": u.name}
@app.get("/api/categories")
def categories(s=Depends(db)): return [row(c) for c in s.scalars(select(Category).order_by(Category.name))]
@app.get("/api/wishlist")
def wishlist(u=Depends(user), s=Depends(db)): return [r.product_id for r in s.scalars(select(Wish).where(Wish.user_id == u.id))]
@app.put("/api/wishlist/{pid}")
def wish_add(pid: int, u=Depends(user), s=Depends(db)):
    live(s, pid)
    if not s.scalar(select(Wish).where(Wish.user_id == u.id, Wish.product_id == pid)): s.add(Wish(user_id=u.id, product_id=pid)); s.commit()
    return {"ok": True}
@app.delete("/api/wishlist/{pid}")
def wish_del(pid: int, u=Depends(user), s=Depends(db)):
    for w in s.scalars(select(Wish).where(Wish.user_id == u.id, Wish.product_id == pid)): s.delete(w)
    s.commit(); return {"ok": True}
@app.get("/api/orders/{oid}")
def order_detail(oid: int, u=Depends(user), s=Depends(db)):
    o = s.get(Order, oid)
    if not o or (o.user_id != u.id and not u.is_admin): _fail(404, "Order not found")
    lines = [row(i) | {"name": s.get(Product, i.product_id).name} for i in s.scalars(select(OrderItem).where(OrderItem.order_id == oid))]
    steps = ["PLACED", "SHIPPED", "DELIVERED"]
    return row(o) | {"items": lines, "tracking": [{"step": t, "done": o.status in steps and steps.index(o.status) >= i} for i, t in enumerate(steps)]}

@app.put("/api/admin/products/{pid}")
def edit_product(pid: int, b: Edit, a=Depends(admin), s=Depends(db)):
    p = live(s, pid); d = b.model_dump(exclude_unset=True)
    if "stock" in d: s.get(Inventory, pid).stock = d.pop("stock")
    for k, v in d.items(): setattr(p, k, v)
    s.commit(); return show(s, p)
@app.post("/api/admin/categories", status_code=201)
def add_category(b: NewCategory, a=Depends(admin), s=Depends(db)):
    if s.scalar(select(Category).where(Category.name == b.name)): _fail(409, "Category already exists")
    c = Category(name=b.name); s.add(c); s.commit(); return {"id": c.id}
@app.put("/api/admin/categories/{cid}")
def rename_category(cid: int, b: NewCategory, a=Depends(admin), s=Depends(db)):
    c = s.get(Category, cid) or _fail(404, "Category not found"); c.name = b.name; s.commit(); return row(c)
@app.get("/api/admin/inventory")
def inventory(a=Depends(admin), s=Depends(db)):
    return [{"product_id": p.id, "name": p.name, "stock": s.get(Inventory, p.id).stock} for p in s.scalars(select(Product).where(Product.active).order_by(Product.id))]
@app.get("/api/admin/customers")
def customers(a=Depends(admin), s=Depends(db)):
    return [{"id": u.id, "name": u.name, "email": u.email, "orders": s.scalar(select(func.count(Order.id)).where(Order.user_id == u.id))}
            for u in s.scalars(select(User).where(User.is_admin.is_(False)).order_by(User.id))]
@app.get("/api/admin/payments")
def payments(a=Depends(admin), s=Depends(db)): return [row(p) for p in s.scalars(select(Payment).order_by(Payment.id.desc()))]
