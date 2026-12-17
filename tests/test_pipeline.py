import os, sys, json, pytest
from types import SimpleNamespace as NS
from unittest.mock import MagicMock
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
R = os.path.join(os.path.dirname(__file__), "..")
sys.path[:0] = [os.path.join(R, "backend"), os.path.join(R, "consumer")]

def test_failed_send_stays_pending(tmp_path):
    from app.db import Base, emit
    from publisher import publish_pending
    engine = create_engine(f"sqlite:///{tmp_path}/o.db"); Base.metadata.create_all(engine); S = sessionmaker(engine)
    with S() as s: emit(s, "cart_events", "CART_ITEM_SET", 1); s.commit()
    broken = MagicMock(); broken.send.side_effect = RuntimeError("Kafka down")
    with pytest.raises(RuntimeError): publish_pending(broken, S)
    good = MagicMock()
    assert publish_pending(good, S) == 1
    assert publish_pending(good, S) == 0

def test_consumer_saves_before_commit(tmp_path):
    from consumer import handle
    root = tmp_path / "raw"; c = MagicMock()
    c.commit.side_effect = lambda: None if list(root.rglob("*.jsonl")) else pytest.fail("committed before saving")
    ok = NS(topic="cart_events", offset=0, value=json.dumps({"event_id": "e1"}).encode())
    bad = NS(topic="cart_events", offset=1, value=b"not json")
    assert handle(c, {"p0": [ok, bad]}, root) == 2
    assert len(list(root.rglob("*.jsonl"))) == 1
    assert len(list((tmp_path / "dead_letter").glob("*.jsonl"))) == 1
    c.commit.assert_called_once()

def test_airflow_status_parses_api(monkeypatch):
    """Uses a small fake Airflow server. Real Airflow is NOT tested here."""
    import threading, json as j
    from http.server import BaseHTTPRequestHandler, HTTPServer
    sys.path.insert(0, os.path.join(R, "backend"))
    import app.analytics as an
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a): pass
        def _send(self, body, code=200):
            self.send_response(code); self.send_header("Content-Type", "application/json"); self.end_headers(); self.wfile.write(j.dumps(body).encode())
        def do_POST(self): self.rfile.read(int(self.headers.get("Content-Length", 0))); self._send({"access_token": "t"}, 201)
        def do_GET(self):
            if "dagRuns" in self.path: self._send({"dag_runs": [{"dag_run_id": "r1", "state": "failed", "end_date": "2026-12-16T10:00:00Z"}, {"dag_run_id": "r0", "state": "success", "end_date": "2026-12-16T09:55:00Z"}]})
            else: self._send({"is_paused": False, "timetable_summary": "*/5 * * * *", "next_dagrun_run_after": "2026-12-16T10:05:00Z"})
    srv = HTTPServer(("127.0.0.1", 0), H); threading.Thread(target=srv.serve_forever, daemon=True).start()
    r = an.airflow_status(f"http://127.0.0.1:{srv.server_port}"); srv.shutdown()
    assert r["reachable"] and r["is_paused"] is False and r["last_run_state"] == "failed" and r["last_success"] == "2026-12-16T09:55:00Z"
