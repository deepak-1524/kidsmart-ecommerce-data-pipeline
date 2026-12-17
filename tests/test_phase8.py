import os, sys, subprocess
def test_phase8_flow_in_clean_process():
    """Runs in its own process so it gets its own database (the other API test uses a different one)."""
    here = os.path.dirname(__file__)
    env = {k: v for k, v in os.environ.items() if k not in ("DATABASE_URL", "KIDSMART_DATA")}
    r = subprocess.run([sys.executable, "-m", "pytest", os.path.join(here, "flow_phase8.py"), "-q", "-p", "no:cacheprovider", "-W", "ignore"], capture_output=True, text=True, env=env)
    assert r.returncode == 0, r.stdout[-3000:] + r.stderr[-1000:]
