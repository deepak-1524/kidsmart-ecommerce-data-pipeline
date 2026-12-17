import os
from app.db import *
from app.main import hashpw
DATA = {"Toys":"Spinning Top,Wooden Train,Plush Bear","Educational Toys":"Abacus,Alphabet Board,Science Kit","Baby Products":"Baby Walker,Crib Mobile,Soft Rattle",
"Baby Care":"Baby Lotion,Baby Shampoo,Soft Wipes","School Supplies":"School Bag,Pencil Box,Water Bottle","Kids Clothing":"Cotton T-Shirt,Denim Dungaree,Party Frock",
"Kids Footwear":"Sneakers,Sandals,Rain Boots","Board Games":"Ludo,Snakes and Ladders,Junior Chess","Outdoor Games":"Flying Disc,Kite,Skipping Rope",
"Puzzles":"Animal Jigsaw,World Map Puzzle,Number Puzzle","Electronic Toys":"Musical Keyboard,Talking Robot,Light Drum","Remote-Controlled Cars":"Racing Car,Monster Truck,Stunt Car",
"Dolls":"Rag Doll,Fashion Doll,Doll House","Building Blocks":"Block Set,Magnetic Tiles,Castle Kit","Sports Equipment":"Cricket Set,Football,Badminton Set",
"Children's Books":"Story Collection,Colouring Book,Picture Atlas","Art and Craft":"Crayon Set,Watercolour Kit,Clay Pack"}
Base.metadata.create_all(engine)
with Session() as s:
    if s.query(Product).count(): raise SystemExit("Already seeded")
    n = 0
    for cat, names in DATA.items():
        c = Category(name=cat); s.add(c); s.flush()
        for name in names.split(","):
            n += 1
            p = Product(name=name, category_id=c.id, subcategory=cat, description=f"{name} for children.", brand="KidSmart",
                        price=149 + (n * 97) % 1400, discount=(n % 4) * 5, age_group=["0-2","3-5","6-8","9-12"][n % 4], image_url=f"/images/{c.id}.svg")
            s.add(p); s.flush(); s.add(Inventory(product_id=p.id, stock=5 + n % 40))
    pw = os.getenv("ADMIN_PASSWORD")
    if pw: s.add(User(name="Admin", email="admin@kidsmart.local", password=hashpw(pw), is_admin=True))
    sp = os.getenv("SAMPLE_PASSWORD")
    if sp: s.add(User(name="Sample Customer", email="customer@kidsmart.local", password=hashpw(sp)))
    s.commit(); print(f"Seeded {n} products")
