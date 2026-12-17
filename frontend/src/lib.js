import { useEffect, useState } from "react";
import axios from "axios";
export const api = axios.create({ baseURL: "/api" });
api.interceptors.request.use(c => { const t = localStorage.getItem("token"); if (t) c.headers.Authorization = `Bearer ${t}`; return c; });
export const fail = e => alert(typeof e.response?.data?.detail === "string" ? e.response.data.detail : "Request failed. Check your input and that the backend is running.");
export const rs = n => "₹" + Number(n).toFixed(2);
export function useGet(url, params) {
  const [data, set] = useState(null), [n, setN] = useState(0);
  useEffect(() => { let on = true; api.get(url, { params }).then(r => on && set(r.data)).catch(fail); return () => { on = false; }; }, [url, JSON.stringify(params), n]);
  return [data, () => setN(n + 1)];
}
