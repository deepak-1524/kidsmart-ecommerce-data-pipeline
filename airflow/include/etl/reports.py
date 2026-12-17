"""Rebuilds every report from the de-duplicated event store, so reruns never double count."""
import json, os, shutil
from datetime import datetime
import pandas as pd
from include.etl import incremental as inc

ITEM = ["order_id", "customer_id", "date", "month", "product_id", "product_name", "category", "quantity", "unit_price", "amount", "status"]
RANK = {"ORDER_CREATED": 0, "ORDER_SHIPPED": 1, "ORDER_DELIVERED": 2, "ORDER_CANCELLED": 3}
SHEETS = {"Orders": "cleaned_orders", "Customers": "cleaned_customers", "Products": "cleaned_products", "Daily Sales": "daily_sales",
          "Monthly Sales": "monthly_sales", "Category Analysis": "category_sales", "Product Performance": "product_performance",
          "Payment Analysis": "payment_summary", "Inventory Analysis": "inventory_summary"}

def build(events, products):
    events = sorted(events, key=lambda e: e["event_timestamp"])
    status = {}
    for e in events:
        k = e["event_type"]
        if k in RANK and RANK[k] >= RANK.get(status.get(e.get("order_id")), -1): status[e.get("order_id")] = k
    rows, bad = [], []
    for e in events:
        if e["event_type"] != "ORDER_CREATED": continue
        t = pd.Timestamp(e["event_timestamp"]); when = (t.tz_localize("UTC") if t.tzinfo is None else t).tz_convert("Asia/Kolkata")
        for i in e.get("items") or [{}]:
            try:
                q, p = int(i["quantity"]), float(i["unit_price"])
                if q <= 0 or not p >= 0 or not e.get("order_id"): raise ValueError
            except (KeyError, TypeError, ValueError): bad.append({"event_id": e["event_id"], "item": json.dumps(i)}); continue
            rows.append([e["order_id"], e.get("customer_id"), when.strftime("%Y-%m-%d"), when.strftime("%Y-%m"), i.get("product_id"),
                         i.get("product_name") or "Unknown", i.get("category") or "Unknown", q, p, round(q * p, 2), status[e["order_id"]].replace("ORDER_", "").replace("CREATED", "PLACED")])
    orders = pd.DataFrame(rows, columns=ITEM)
    sold = orders[orders.status != "CANCELLED"]
    def sales(by): return sold.groupby(by, as_index=False).agg(orders=("order_id", "nunique"), units=("quantity", "sum"), revenue=("amount", "sum"))
    users = sorted({e["customer_id"] for e in events if e.get("customer_id") is not None and e["event_type"] == "USER_REGISTERED"} | set(orders.customer_id.dropna()))  # customers = registered or placed a valid order (admin logins and rejected orders do not count)
    spend = sold.groupby("customer_id").agg(orders=("order_id", "nunique"), spent=("amount", "sum"))
    customers = pd.DataFrame({"customer_id": users})
    for c in ["orders", "spent"]: customers[c] = customers.customer_id.map(spend[c].to_dict()).fillna(0)
    pay = pd.DataFrame([[e["event_type"].replace("PAYMENT_", ""), float(e.get("amount", 0))] for e in events if e["event_type"].startswith("PAYMENT_")], columns=["status", "amount"])
    payments = pay.groupby("status", as_index=False).agg(payments=("amount", "size"), amount=("amount", "sum"))
    n, revenue = sold.order_id.nunique(), round(sold.amount.sum(), 2)
    summary = pd.DataFrame([{"total_revenue": revenue, "total_orders": n, "average_order_value": round(revenue / n, 2) if n else 0,
                             "total_customers": len(users), "cancelled_orders": orders[orders.status == "CANCELLED"].order_id.nunique()}])
    return {"cleaned_orders": orders, "cleaned_customers": customers, "cleaned_products": products, "sales_summary": summary,
            "daily_sales": sales("date"), "monthly_sales": sales("month"), "category_sales": sales("category"),
            "product_performance": sales(["product_id", "product_name"]).sort_values("units", ascending=False),
            "payment_summary": payments, "inventory_summary": products.assign(low_stock=products.stock < 10).sort_values("stock"),
            "rejected_orders": pd.DataFrame(bad, columns=["event_id", "item"])}

def generate():
    store = inc.DATA / "processed/events.jsonl"
    events = [json.loads(l) for l in store.read_text().splitlines() if l.strip()] if store.exists() else []
    snap = inc.DATA / "snapshot/products.csv"
    products = pd.read_csv(snap) if snap.exists() else pd.DataFrame(columns=["product_id", "name", "category", "price", "discount", "stock"])
    frames = build(events, products)
    out = inc.DATA / "output"; (out / "backups").mkdir(parents=True, exist_ok=True)
    for name, df in frames.items():
        df.to_csv(out / f"{name}.tmp", index=False); os.replace(out / f"{name}.tmp", out / f"{name}.csv")
    tmp = out / "tmp_report.xlsx"
    with pd.ExcelWriter(tmp, engine="openpyxl") as w:
        for sheet, name in SHEETS.items(): frames[name].to_excel(w, sheet_name=sheet, index=False)
    final = out / "kidsmart_analytics_report.xlsx"; os.replace(tmp, final)
    shutil.copy(final, out / "backups" / f"report_{datetime.now():%Y%m%d_%H%M%S}.xlsx")
    return str(out)

def check():
    out = inc.DATA / "output"
    missing = [n for n in [*SHEETS.values(), "sales_summary"] if not (out / f"{n}.csv").exists()]
    if missing or pd.ExcelFile(out / "kidsmart_analytics_report.xlsx").sheet_names != list(SHEETS): raise ValueError(f"Bad output {missing}")
