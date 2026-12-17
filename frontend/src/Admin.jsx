import { useState } from "react";
import { api, fail, rs, useGet } from "./lib.js";

const COLORS = ["#0d6efd", "#198754", "#fd7e14", "#6f42c1", "#dc3545", "#20c997", "#ffc107", "#6c757d"];
const Bars = ({ rows, label, value, money }) => {
  const max = Math.max(1, ...rows.map(r => r[value]));
  return <div>{rows.map((r, i) => <div key={i} className="d-flex align-items-center mb-1" style={{ fontSize: 13 }}>
    <span className="text-truncate" style={{ width: 150 }} title={r[label]}>{r[label]}</span>
    <div className="flex-grow-1 mx-2 bg-light" style={{ height: 14 }}><div style={{ width: `${(r[value] / max) * 100}%`, height: "100%", background: COLORS[i % 8] }} /></div>
    <span style={{ width: 90 }} className="text-end">{money ? rs(r[value]) : r[value]}</span></div>)}
    {!rows.length && <small className="text-muted">No data in this range.</small>}</div>;
};
const Line = ({ rows, label, value }) => {
  if (!rows.length) return <small className="text-muted">No data in this range.</small>;
  const W = 520, H = 160, max = Math.max(1, ...rows.map(r => r[value])), x = i => 30 + (rows.length < 2 ? 230 : (i * (W - 50)) / (rows.length - 1)), y = v => H - 25 - (v / max) * (H - 45);
  return <svg viewBox={`0 0 ${W} ${H}`} className="w-100"><polyline fill="none" stroke="#0d6efd" strokeWidth="2" points={rows.map((r, i) => `${x(i)},${y(r[value])}`).join(" ")} />
    {rows.map((r, i) => <g key={i}><circle cx={x(i)} cy={y(r[value])} r="3" fill="#0d6efd"><title>{r[label]}: {rs(r[value])}</title></circle>
      {(rows.length < 8 || i % Math.ceil(rows.length / 7) === 0) && <text x={x(i)} y={H - 8} fontSize="9" textAnchor="middle">{String(r[label]).slice(5) || r[label]}</text>}</g>)}
    <text x="2" y="12" fontSize="10">max {rs(max)}</text></svg>;
};
const Box = ({ title, children, cls = "col-md-6" }) => <div className={cls + " mb-3"}><div className="card h-100"><div className="card-body"><h6>{title}</h6>{children}</div></div></div>;
const Stat = ({ t, v }) => <div className="col-6 col-md-2 mb-3"><div className="card text-center"><div className="card-body p-2"><small className="text-muted">{t}</small><div className="fs-5 fw-bold">{v}</div></div></div></div>;

function download(name) {
  api.get(`/admin/download/${name}`, { responseType: "blob" }).then(r => {
    const a = document.createElement("a"); a.href = URL.createObjectURL(r.data); a.download = name; a.click(); URL.revokeObjectURL(a.href);
  }).catch(fail);
}

function Dashboard() {
  const [range, setRange] = useState({ start: "", end: "" });
  const [d] = useGet("/admin/analytics", Object.fromEntries(Object.entries(range).filter(([, v]) => v)));
  const [files] = useGet("/admin/downloads");
  if (!d) return <p>Loading…</p>;
  return <>
    <div className="row g-2 mb-3"><div className="col-auto"><input type="date" className="form-control" onChange={e => setRange({ ...range, start: e.target.value })} /></div>
      <div className="col-auto"><input type="date" className="form-control" onChange={e => setRange({ ...range, end: e.target.value })} /></div>
      <div className="col-auto align-self-center text-muted">Date filter (India time). Numbers come from the ETL output files, so they update after each Airflow run.</div></div>
    {!d.ready ? <div className="alert alert-warning">{d.message}</div> : <>
      <div className="row"><Stat t="Revenue" v={rs(d.totals.revenue)} /><Stat t="Orders" v={d.totals.orders} /><Stat t="Avg order" v={rs(d.totals.average_order_value)} />
        <Stat t="Buying customers" v={d.totals.customers_with_orders} /><Stat t="Registered" v={d.totals.registered_customers} /><Stat t="Products" v={d.totals.products} /></div>
      <div className="row">
        <Box title="Daily revenue"><Line rows={d.daily_revenue} label="date" value="revenue" /></Box>
        <Box title="Monthly revenue"><Bars rows={d.monthly_revenue} label="month" value="revenue" money /></Box>
        <Box title="Category-wise sales"><Bars rows={d.category_sales} label="category" value="revenue" money /></Box>
        <Box title="Top-selling products (units)"><Bars rows={d.top_products} label="product_name" value="units" /></Box>
        <Box title="Order status"><Bars rows={Object.entries(d.order_status).map(([k, v]) => ({ k, v }))} label="k" value="v" /></Box>
        <Box title="Payments (all time)"><Bars rows={d.payments.map(p => ({ ...p, k: `${p.status} (${p.payments})` }))} label="k" value="amount" money /></Box>
        <Box title={`Inventory: ${d.inventory.low_stock} products low on stock (under 10)`} cls="col-12"><Bars rows={d.inventory.items} label="name" value="stock" /></Box>
      </div></>}
    <h6>Downloads</h6>{(files || []).map(f => <button key={f} className="btn btn-sm btn-outline-secondary me-2 mb-2" onClick={() => download(f)}>{f}</button>)}
    {files && !files.length && <small className="text-muted">No files yet.</small>}</>;
}

const when = t => t ? new Date(t).toLocaleString() : "never";
function Status() {
  const [s, reload] = useGet("/admin/status");
  if (!s) return <p>Checking services…</p>;
  const { kafka: k, airflow: a, files: f } = s;
  const pill = (ok, yes, no) => <span className={"badge " + (ok ? "bg-success" : "bg-danger")}>{ok ? yes : no}</span>;
  return <><button className="btn btn-sm btn-outline-primary mb-3" onClick={reload}>Refresh</button><div className="row">
    <Box title={<>Kafka {pill(k.connected, "connected", "NOT connected")}</>}>
      {k.connected ? <><small>{k.servers} · consumer group {k.consumer.group}: {k.consumer.state}{k.consumer.total_lag != null && ` · lag ${k.consumer.total_lag}`}</small>
        <table className="table table-sm mt-2"><thead><tr><th>Topic</th><th>Messages</th><th>Lag</th></tr></thead><tbody>{Object.entries(k.topics).map(([t, v]) => <tr key={t}><td>{t}</td><td>{v.exists ? v.messages : "missing"}</td><td>{v.lag ?? "?"}</td></tr>)}</tbody></table></> : <small className="text-danger">{k.error}</small>}</Box>
    <Box title={<>Airflow {pill(a.reachable && !a.error, "reachable", "NOT available")}</>}>
      {a.reachable && !a.error ? <ul className="list-unstyled mb-0"><li>DAG: {a.is_paused ? "paused" : "active"}</li><li>Schedule: {String(a.schedule)}</li><li>Next run: {when(a.next_run)}</li>
        <li>Last run: {a.last_run_state || "none yet"}</li><li>Last success: {when(a.last_success)}</li></ul> : <small className="text-danger">{a.error}</small>}</Box>
    <Box title="Raw events and files" cls="col-12"><ul className="list-unstyled mb-0"><li>Raw event files: {f.raw_files}, events saved by the consumer: {f.raw_events}</li>
      <li>Last ETL checkpoint: {when(f.checkpoint_updated)}</li><li>Last CSV: {f.last_csv ? `${f.last_csv.name} (${when(f.last_csv.modified)})` : "none"}</li>
      <li>Last Excel: {f.last_excel ? `${f.last_excel.name} (${when(f.last_excel.modified)})` : "none"}</li></ul></Box></div></>;
}

function Table({ rows, cols }) {
  return <div className="table-responsive"><table className="table table-sm"><thead><tr>{cols.map(c => <th key={c}>{c}</th>)}</tr></thead>
    <tbody>{(rows || []).map((r, i) => <tr key={i}>{cols.map(c => <td key={c}>{String(r[c])}</td>)}</tr>)}</tbody></table></div>;
}
function Orders() {
  const [list, reload] = useGet("/admin/orders"), next = { PLACED: "SHIPPED", SHIPPED: "DELIVERED" };
  return <div className="table-responsive"><table className="table table-sm"><thead><tr><th>#</th><th>User</th><th>Total</th><th>Status</th><th /></tr></thead><tbody>{(list || []).map(o => <tr key={o.id}>
    <td>{o.id}</td><td>{o.user_id}</td><td>{rs(o.total)}</td><td>{o.status}</td><td>
      {next[o.status] && <button className="btn btn-sm btn-primary me-1" onClick={() => api.put(`/admin/orders/${o.id}/${next[o.status]}`).then(reload).catch(fail)}>Mark {next[o.status]}</button>}
      {["PLACED", "SHIPPED"].includes(o.status) && <button className="btn btn-sm btn-outline-danger" onClick={() => api.put(`/admin/orders/${o.id}/CANCELLED`).then(reload).catch(fail)}>Cancel</button>}</td></tr>)}</tbody></table></div>;
}
function Products() {
  const [list, reload] = useGet("/products"), [cats, reloadCats] = useGet("/categories"), [n, setN] = useState({ name: "", category_id: "", price: "", stock: "" }), [cat, setCat] = useState("");
  const edit = (id, body) => api.put(`/admin/products/${id}`, body).then(reload).catch(fail);
  const ask = (id, field, now, num) => { const v = prompt(`New ${field}`, now); if (v !== null && v !== "") edit(id, { [field]: num ? Number(v) : v }); };
  return <>
    <div className="row g-2 mb-3">{[["name", "Name"], ["price", "Price"], ["stock", "Stock"]].map(([k, ph]) => <div className="col" key={k}><input className="form-control" placeholder={ph} value={n[k]} onChange={e => setN({ ...n, [k]: e.target.value })} /></div>)}
      <div className="col"><select className="form-select" value={n.category_id} onChange={e => setN({ ...n, category_id: e.target.value })}><option value="">Category</option>{(cats || []).map(c => <option key={c.id} value={c.id}>{c.name}</option>)}</select></div>
      <div className="col-auto"><button className="btn btn-success" onClick={() => api.post("/admin/products", { name: n.name, category_id: +n.category_id, price: +n.price, stock: +n.stock }).then(() => { setN({ name: "", category_id: "", price: "", stock: "" }); reload(); }).catch(fail)}>Add product</button></div></div>
    <div className="input-group mb-3" style={{ maxWidth: 420 }}><input className="form-control" placeholder="New category name" value={cat} onChange={e => setCat(e.target.value)} />
      <button className="btn btn-outline-success" onClick={() => api.post("/admin/categories", { name: cat }).then(() => { setCat(""); reloadCats(); }).catch(fail)}>Add category</button></div>
    <div className="table-responsive"><table className="table table-sm"><thead><tr><th>Name</th><th>Category</th><th>Price</th><th>Discount %</th><th>Stock</th><th /></tr></thead><tbody>{(list || []).map(p => <tr key={p.id}>
      <td>{p.name}</td><td>{p.category}</td>
      <td><button className="btn btn-link p-0" onClick={() => ask(p.id, "price", p.price, true)}>{rs(p.price)}</button></td>
      <td><button className="btn btn-link p-0" onClick={() => ask(p.id, "discount", p.discount, true)}>{p.discount}</button></td>
      <td><button className="btn btn-link p-0" onClick={() => ask(p.id, "stock", p.stock, true)}>{p.stock}</button></td>
      <td><button className="btn btn-sm btn-outline-danger" onClick={() => confirm(`Delete ${p.name}?`) && api.delete(`/admin/products/${p.id}`).then(reload).catch(fail)}>Delete</button></td></tr>)}</tbody></table></div><small className="text-muted">Click a price, discount or stock number to change it.</small></>;
}

export default function Admin() {
  const [tab, setTab] = useState("Dashboard"), [me] = useGet("/me"), [customers] = useGet("/admin/customers"), [payments] = useGet("/admin/payments");
  if (me && !me.is_admin) return <div className="alert alert-danger">Admins only. Log in as the admin on the Account page.</div>;
  const tabs = { Dashboard: <Dashboard />, "System status": <Status />, Orders: <Orders />, Products: <Products />,
    Customers: <Table rows={customers} cols={["id", "name", "email", "orders"]} />, Payments: <Table rows={payments} cols={["id", "order_id", "status", "amount"]} /> };
  return <><ul className="nav nav-tabs mb-3">{Object.keys(tabs).map(t => <li key={t} className="nav-item"><button className={"nav-link " + (t === tab ? "active" : "")} onClick={() => setTab(t)}>{t}</button></li>)}</ul>{tabs[tab]}</>;
}
