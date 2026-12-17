import os, uuid
from datetime import datetime, timezone
from sqlalchemy import create_engine, ForeignKey, JSON, UniqueConstraint
from sqlalchemy.orm import DeclarativeBase, Mapped as M, mapped_column as col, sessionmaker

URL = os.getenv("DATABASE_URL", "sqlite:///kidsmart.db")
engine = create_engine(URL, connect_args={"check_same_thread": False} if URL.startswith("sqlite") else {})
Session = sessionmaker(engine)
now = lambda: datetime.now(timezone.utc)
FK = ForeignKey

class Base(DeclarativeBase): pass
class Row: id: M[int] = col(primary_key=True)
class User(Row, Base):
    __tablename__="users"; name: M[str]; email: M[str]=col(unique=True); password: M[str]; is_admin: M[bool]=col(default=False)
class Category(Row, Base):
    __tablename__="categories"; name: M[str]=col(unique=True)
class Product(Row, Base):
    __tablename__="products"
    name: M[str]; category_id: M[int]=col(FK("categories.id")); subcategory: M[str]; description: M[str]; brand: M[str]
    price: M[float]; discount: M[int]=col(default=0); age_group: M[str]; image_url: M[str]; rating: M[float]=col(default=0)
    active: M[bool]=col(default=True); created_at: M[datetime]=col(default=now)
class Inventory(Base):
    __tablename__="inventory"; product_id: M[int]=col(FK("products.id"), primary_key=True); stock: M[int]
class Cart(Row, Base):
    __tablename__="carts"; user_id: M[int]=col(FK("users.id"), unique=True)
class CartItem(Row, Base):
    __tablename__="cart_items"; __table_args__=(UniqueConstraint("cart_id","product_id"),)
    cart_id: M[int]=col(FK("carts.id")); product_id: M[int]=col(FK("products.id")); quantity: M[int]
class Order(Row, Base):
    __tablename__="orders"; user_id: M[int]=col(FK("users.id")); status: M[str]; total: M[float]; created_at: M[datetime]=col(default=now)
class OrderItem(Row, Base):
    __tablename__="order_items"; order_id: M[int]=col(FK("orders.id")); product_id: M[int]=col(FK("products.id")); quantity: M[int]; unit_price: M[float]
class Payment(Row, Base):
    __tablename__="payments"; order_id: M[int]=col(FK("orders.id")); status: M[str]; amount: M[float]
class Review(Row, Base):
    __tablename__="reviews"; __table_args__=(UniqueConstraint("user_id","product_id"),)
    user_id: M[int]=col(FK("users.id")); product_id: M[int]=col(FK("products.id")); rating: M[int]; comment: M[str]
class Wish(Row, Base):
    __tablename__="wishlist"; __table_args__=(UniqueConstraint("user_id","product_id"),)
    user_id: M[int]=col(FK("users.id")); product_id: M[int]=col(FK("products.id"))
class Outbox(Row, Base):
    __tablename__="outbox"; event_id: M[str]=col(unique=True); topic: M[str]; payload: M[dict]=col(JSON); published_at: M[datetime|None]

def emit(s, topic, kind, customer_id=None, **data):
    """Saved in the SAME transaction as the business change."""
    eid = str(uuid.uuid4())
    s.add(Outbox(event_id=eid, topic=topic, payload=dict(event_id=eid, event_type=kind,
          event_timestamp=now().isoformat(), customer_id=customer_id, **data)))
