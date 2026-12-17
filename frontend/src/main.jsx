import { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { BrowserRouter, Routes, Route, Link, useParams, useNavigate } from "react-router-dom";
import { api, fail, rs, useGet } from "./lib.js";
import Admin from "./Admin.jsx";
import "bootstrap/dist/css/bootstrap.min.css";

const addWish = id => api.put(`/wishlist/${id}`).then(() => alert("Saved to wishlist")).catch(fail);
const addCart = (id, quantity = 1) => api.put("/cart", { product_id: id, quantity }).then(() => alert("Added to cart")).catch(fail);

function Card({ p }) {
  return <div className="col-6 col-md-3"><div className="card h-100">
    <img src={p.image_url || "/images/1.svg"} className="card-img-top" alt={p.name} />
    <div className="card-body"><Link to={`/product/${p.id}`}>{p.name}</Link>
      <div><b>{rs(p.final_price)}</b> {p.discount > 0 && <s className="text-muted">{rs(p.price)}</s>}</div>
      <small>★ {p.rating} · Age {p.age_group}</small>
      <button className="btn btn-sm btn-primary w-100 mt-2" disabled={!p.stock} onClick={() => addCart(p.id)}>{p.stock ? "Add to cart" : "Out of stock"}</button>
    </div></div></div>;
}
function Home({ wishlist }) {
  const [f, setF] = useState({ q: "", category: "", min_price: "", max_price: "", sort: "name" }), [text, setText] = useState("");
  const [all] = useGet("/products"), [saved, reloadWish] = useGet("/wishlist");
  const [list] = useGet("/products", Object.fromEntries(Object.entries(f).filter(([, v]) => v !== "")));
  const cats = [...new Set((all || []).map(p => p.category))];
  const field = (k, ph) => <input className="form-control" type="number" min="0" placeholder={ph} value={f[k]} onChange={e => setF({ ...f, [k]: e.target.value })} />;
  const shown = (list || []).filter(p => !wishlist || (saved || []).includes(p.id));
  return <>
    <form className="row g-2 mb-3" onSubmit={e => { e.preventDefault(); setF({ ...f, q: text }); }}>
      <div className="col-md-4"><input className="form-control" placeholder="Search, then press Enter" value={text} onChange={e => setText(e.target.value)} /></div>
      <div className="col-md-3"><select className="form-select" onChange={e => setF({ ...f, category: e.target.value })}><option value="">All categories</option>{cats.map(c => <option key={c}>{c}</option>)}</select></div>
      <div className="col">{field("min_price", "Min ₹")}</div><div className="col">{field("max_price", "Max ₹")}</div>
      <div className="col-md-2"><select className="form-select" onChange={e => setF({ ...f, sort: e.target.value })}><option value="name">Name</option><option value="price_asc">Price: low</option><option value="price_desc">Price: high</option><option value="rating">Rating</option></select></div>
    </form>
    {list && !shown.length && <p>No products found.</p>}
    <div className="row g-3">{shown.map(p => <Card key={p.id} p={p} />)}</div>
  </>;
}
function Detail() {
  const { id } = useParams();
  const [p] = useGet(`/products/${id}`), [revs, reload] = useGet(`/products/${id}/reviews`);
  const [r, setR] = useState({ rating: 5, comment: "" });
  if (!p) return <p>Loading…</p>;
  return <div className="row">
    <div className="col-md-5"><img src={p.image_url || "/images/1.svg"} className="img-fluid" alt={p.name} /></div>
    <div className="col-md-7"><h2>{p.name}</h2><p>{p.description}</p><p>{p.brand} · {p.category} · Stock {p.stock}</p><h4>{rs(p.final_price)}</h4>
      <button className="btn btn-primary me-2" disabled={!p.stock} onClick={() => addCart(p.id)}>Add to cart</button>
      <button className="btn btn-outline-danger" onClick={() => addWish(p.id)}>♡ Wishlist</button>
      <h5 className="mt-4">Reviews</h5>{revs?.map((x, i) => <p key={i}>★ {x.rating} {x.comment}</p>)}
      <div className="input-group"><select className="form-select flex-grow-0 w-auto" value={r.rating} onChange={e => setR({ ...r, rating: +e.target.value })}>{[5,4,3,2,1].map(n => <option key={n}>{n}</option>)}</select>
        <input className="form-control" placeholder="Your review" onChange={e => setR({ ...r, comment: e.target.value })} />
        <button className="btn btn-secondary" onClick={() => api.post(`/products/${id}/reviews`, r).then(reload).catch(fail)}>Post</button></div>
    </div></div>;
}
function Cart() {
  const [cart, reload] = useGet("/cart"), [products] = useGet("/products");
  const [bad, setBad] = useState(false), go = useNavigate();
  if (!cart || !products) return <p>Loading… (log in to see your cart)</p>;
  const lines = cart.map(i => ({ ...i, p: products.find(p => p.id === i.product_id) }));
  const pay = () => api.post("/checkout", { simulate_failure: bad }).then(({ data }) => { alert(`Order #${data.order_id}: ${data.status}`); go("/orders"); }).catch(fail);
  return <><h3>Your cart</h3>{lines.map(l => <div key={l.id} className="d-flex gap-3 align-items-center mb-2">
      <span className="flex-grow-1">{l.p?.name || "Unavailable product"}</span>
      <input type="number" min="1" max="20" className="form-control w-auto" value={l.quantity} onChange={e => +e.target.value > 0 && api.put("/cart", { product_id: l.product_id, quantity: +e.target.value }).then(reload).catch(fail)} />
      <span>{rs((l.p?.final_price || 0) * l.quantity)}</span>
      <button className="btn btn-sm btn-outline-danger" onClick={() => api.delete(`/cart/${l.product_id}`).then(reload).catch(fail)}>Remove</button></div>)}
    {lines.length ? <><h4>Total {rs(lines.reduce((t, l) => t + (l.p?.final_price || 0) * l.quantity, 0))}</h4>
      <label className="d-block mb-2"><input type="checkbox" onChange={e => setBad(e.target.checked)} /> Simulate payment failure</label>
      <button className="btn btn-success" onClick={pay}>Pay (simulated) and place order</button></> : <p>Your cart is empty.</p>}</>;
}
function Orders({ admin }) {
  const [list, reload] = useGet(admin ? "/admin/orders" : "/orders");
  const next = { PLACED: "SHIPPED", SHIPPED: "DELIVERED" };
  return <><h3>{admin ? "Admin: all orders" : "Your orders"}</h3>{list?.map(o => <div key={o.id} className="d-flex gap-3 mb-2">
    <span>#{o.id}</span><span>{new Date(o.created_at).toLocaleDateString()}</span><span>{rs(o.total)}</span><span className="badge bg-info align-self-center">{o.status}</span>{!admin && <Link to={`/orders/${o.id}`}>Track</Link>}
    {admin && next[o.status] && <button className="btn btn-sm btn-primary" onClick={() => api.put(`/admin/orders/${o.id}/${next[o.status]}`).then(reload).catch(fail)}>Mark {next[o.status]}</button>}
    {!admin && ["PLACED", "SHIPPED"].includes(o.status) && <button className="btn btn-sm btn-outline-danger" onClick={() => api.post(`/orders/${o.id}/cancel`).then(reload).catch(fail)}>Cancel</button>}
  </div>)}</>;
}
function Track() {
  const { id } = useParams(), [o] = useGet(`/orders/${id}`);
  if (!o) return <p>Loading…</p>;
  return <><h3>Order #{o.id} <span className="badge bg-info">{o.status}</span></h3>
    <div className="d-flex gap-3 my-3">{o.tracking.map(t => <span key={t.step} className={"badge " + (t.done ? "bg-success" : "bg-secondary")}>{t.step}</span>)}</div>
    {o.items.map(i => <p key={i.id}>{i.name} × {i.quantity} — {rs(i.unit_price * i.quantity)}</p>)}<b>Total {rs(o.total)}</b></>;
}
function Account() {
  const [f, setF] = useState({ name: "", email: "", password: "" }), [me, setMe] = useState(null);
  const load = () => localStorage.getItem("token") && api.get("/me").then(r => setMe(r.data)).catch(() => localStorage.removeItem("token"));
  useEffect(() => { load(); }, []);
  const login = () => api.post("/login", f).then(r => { localStorage.setItem("token", r.data.token); load(); }).catch(fail);
  if (me) return <><h3>{me.name}</h3><p>{me.email}</p>
    <div className="input-group mb-3" style={{ maxWidth: 360 }}><input className="form-control" placeholder="New name" onChange={e => setF({ ...f, name: e.target.value })} /><button className="btn btn-outline-primary" onClick={() => f.name && api.put("/me", { name: f.name }).then(load).catch(fail)}>Change name</button></div>{me.is_admin && <Link className="btn btn-dark me-2" to="/admin">Admin dashboard</Link>}
    <button className="btn btn-outline-secondary" onClick={() => { localStorage.removeItem("token"); setMe(null); }}>Log out</button></>;
  return <div style={{ maxWidth: 360 }}>{["name", "email", "password"].map(k => <input key={k} className="form-control mb-2" type={k === "password" ? "password" : "text"} placeholder={k === "name" ? "name (only to register)" : k} onChange={e => setF({ ...f, [k]: e.target.value })} />)}
    <button className="btn btn-primary me-2" onClick={login}>Log in</button>
    <button className="btn btn-outline-primary" onClick={() => api.post("/register", f).then(login).catch(fail)}>Register</button></div>;
}
createRoot(document.getElementById("root")).render(<BrowserRouter>
  <nav className="navbar navbar-dark bg-primary mb-3"><div className="container"><Link className="navbar-brand" to="/">🧸 KidSmart</Link>
    <div className="d-flex gap-3">{[["/wishlist","Wishlist"],["/cart","Cart"],["/orders","Orders"],["/account","Account"]].map(([to, t]) => <Link key={to} className="text-white" to={to}>{t}</Link>)}</div></div></nav>
  <main className="container"><Routes>
    <Route path="/" element={<Home key="all" />} /><Route path="/wishlist" element={<Home key="wish" wishlist />} />
    <Route path="/product/:id" element={<Detail />} /><Route path="/cart" element={<Cart />} />
    <Route path="/orders" element={<Orders key="mine" />} /><Route path="/admin" element={<Admin />} />
    <Route path="/orders/:id" element={<Track />} /><Route path="/account" element={<Account />} />
  </Routes></main></BrowserRouter>);
