"""End-to-end load test against real processes.

Starts the ingest API (uvicorn, 4 workers) and the analytics node, drives them with concurrent
HTTP clients for a fixed duration, waits for the writer to drain, then measures from the stored
rows: accepted == stored (no loss/dup) and accept -> queryable latency.
"""
import asyncio
import os
import signal
import statistics
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import datetime, timezone

import duckdb
import httpx
import redis

sys.path.insert(0, "src")
from common import save  # noqa: E402
from eventsvc.stores import pg, register_source  # noqa: E402

CLIENTS, BATCH, DURATION = int(os.getenv("CLIENTS", 32)), int(os.getenv("BATCH", 500)), float(os.getenv("DURATION", 20))
KEY = "bench-" + uuid.uuid4().hex
TYPES = ["click", "view", "scroll", "purchase"]


def batch() -> list[dict]:
    now = datetime.now(timezone.utc).isoformat()
    return [{"event_id": str(uuid.uuid4()), "source": "web", "type": TYPES[i % 4], "ts": now,
             "user_id": f"u{i % 5000}", "value": float(i)} for i in range(BATCH)]


async def client(http: httpx.AsyncClient, stop: float, lat: list, acc: list):
    while time.time() < stop:
        t = time.perf_counter()
        resp = await http.post("http://127.0.0.1:8001/v1/events", json=batch(), headers={"x-api-key": KEY})
        lat.append(time.perf_counter() - t)
        resp.raise_for_status()
        acc.append(resp.json()["accepted"])


async def drive():
    lat, acc = [], []
    limits = httpx.Limits(max_connections=CLIENTS)
    async with httpx.AsyncClient(timeout=30, limits=limits) as http:
        t0 = time.time()
        await asyncio.gather(*(client(http, t0 + DURATION, lat, acc) for _ in range(CLIENTS)))
        return lat, sum(acc), time.time() - t0


def main():
    r = redis.Redis(decode_responses=True)
    r.delete("events")
    register_source(pg(), "web", KEY)
    tmp = tempfile.mkdtemp()
    db = f"{tmp}/load.duckdb"
    env = {**os.environ, "PYTHONPATH": "src", "DUCKDB_PATH": db, "RATE_CAPACITY": "100000000",
           "RATE_REFILL_PER_S": "100000000"}
    ingest = subprocess.Popen([sys.executable, "-m", "uvicorn", "eventsvc.ingest:app", "--port", "8001",
                               "--workers", "4", "--log-level", "warning"], env=env)
    analytics = subprocess.Popen([sys.executable, "-m", "uvicorn", "eventsvc.analytics:app", "--port", "8002",
                                  "--log-level", "warning"], env=env)
    for _ in range(60):
        try:
            httpx.get("http://127.0.0.1:8001/v1/health"); httpx.get("http://127.0.0.1:8002/v1/health"); break
        except httpx.HTTPError:
            time.sleep(0.25)
    lat, accepted, elapsed = asyncio.run(drive())
    while True:
        h = httpx.get("http://127.0.0.1:8002/v1/health").json()
        if h["stream_len"] == 0 and h["pending"] == 0:
            break
        time.sleep(0.2)
    ingest.send_signal(signal.SIGTERM); analytics.send_signal(signal.SIGTERM)
    ingest.wait(); analytics.wait()
    con = duckdb.connect(db, read_only=True)
    stored, distinct = con.execute("SELECT count(*), count(DISTINCT event_id) FROM events").fetchone()
    p50, p95, p99 = con.execute(
        "SELECT quantile_cont(ms, 0.5), quantile_cont(ms, 0.95), quantile_cont(ms, 0.99) FROM "
        "(SELECT epoch_ms(ingested_at) - epoch_ms(accepted_at) ms FROM events)").fetchone()
    lat.sort()
    out = {
        "clients": CLIENTS, "batch": BATCH, "duration_s": round(elapsed, 2), "accepted": accepted,
        "stored": stored, "stored_distinct": distinct, "ingest_events_per_s": accepted / elapsed,
        "request_latency_ms": {"p50": statistics.median(lat) * 1000, "p99": lat[int(len(lat) * .99)] * 1000},
        "accept_to_queryable_ms": {"p50": p50, "p95": p95, "p99": p99},
    }
    save("load_test.json", out)
    print(out)


if __name__ == "__main__":
    main()
