import uuid

import pytest
from fastapi.testclient import TestClient

from conftest import make_event

API_KEY = "test-key-" + uuid.uuid4().hex


@pytest.fixture
def client(monkeypatch, r, stream):
    from eventsvc import ingest
    from eventsvc.ratelimit import TokenBucket
    from eventsvc.stores import pg, register_source
    monkeypatch.setattr(ingest, "r", r)
    monkeypatch.setattr(ingest, "bucket", TokenBucket(r, capacity=100, refill_per_s=10))
    monkeypatch.setattr(ingest.settings.__class__, "stream", stream, raising=False)
    object.__setattr__(ingest.settings, "stream", stream)
    register_source(pg(), "web", API_KEY)
    ingest._key_cache.clear()
    return TestClient(ingest.app)


def test_partial_success(client, r, stream):
    good = make_event()
    bad = {**make_event(), "ts": "not-a-date"}
    wrong_source = make_event(source="ios")
    resp = client.post("/v1/events", json=[good, bad, wrong_source], headers={"x-api-key": API_KEY})
    assert resp.status_code == 200
    body = resp.json()
    assert body["accepted"] == 1
    assert [x["index"] for x in body["rejected"]] == [1, 2]
    assert r.xlen(stream) == 1


def test_unknown_key(client):
    assert client.post("/v1/events", json=[make_event()], headers={"x-api-key": "nope"}).status_code == 401


def test_batch_limits(client):
    h = {"x-api-key": API_KEY}
    assert client.post("/v1/events", json=[], headers=h).status_code == 422
    assert client.post("/v1/events", json=[make_event()] * 1001, headers=h).status_code == 422


def test_rate_limited(client):
    h = {"x-api-key": API_KEY}
    assert client.post("/v1/events", json=[make_event() for _ in range(100)], headers=h).status_code == 200
    assert client.post("/v1/events", json=[make_event()], headers=h).status_code == 429
