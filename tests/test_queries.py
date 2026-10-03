import json
import time

import pytest
from fastapi.testclient import TestClient

from conftest import make_event


@pytest.fixture
def client(monkeypatch, con):
    from eventsvc import analytics
    from eventsvc.writer import COLUMNS  # noqa: F401
    analytics.state["con"] = con
    rows = []
    for i in range(1000):
        rows.append(make_event(type_="click" if i % 4 else "view", user=f"u{i % 250}",
                               value=float(i), minutes_ago=1 + (i % 30)))
    import pandas as pd
    df = pd.DataFrame(rows)
    df["ts"] = pd.to_datetime(df["ts"], utc=True, format="ISO8601")
    con.execute("INSERT INTO events SELECT CAST(event_id AS UUID), source, type, ts, user_id, value, NULL, "
                "now(), now() FROM df")
    return TestClient(analytics.app)   # no lifespan: we injected the connection


def test_counts_sum_to_total(client):
    rows = client.get("/v1/query/counts?bucket=minute").json()
    assert sum(r["count"] for r in rows) == 1000


def test_top(client):
    top = client.get("/v1/query/top?dim=type&k=2").json()
    assert top == [{"type": "click", "count": 750}, {"type": "view", "count": 250}]


def test_uniques_reports_exact_and_error(client):
    # DuckDB's HyperLogLog is coarse at small cardinalities (see bench/hll_error.py); the API
    # reports the error alongside the estimate so callers can ask for exact when it matters.
    u = client.get("/v1/query/uniques?exact=true").json()
    assert u["exact_unique_users"] == 250
    assert u["relative_error"] == pytest.approx((u["approx_unique_users"] - 250) / 250)


def test_percentiles(client):
    p = client.get("/v1/query/percentiles").json()
    assert p["n"] == 1000 and abs(p["p50"] - 499.5) < 1e-6
