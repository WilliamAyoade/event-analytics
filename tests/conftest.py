import uuid
from datetime import datetime, timedelta, timezone

import pytest
import redis

from eventsvc.stores import duck


@pytest.fixture
def r():
    c = redis.Redis.from_url("redis://localhost:6379/15", decode_responses=True)
    c.flushdb()
    yield c
    c.flushdb()


@pytest.fixture
def stream():
    return f"test-{uuid.uuid4().hex[:8]}"


@pytest.fixture
def con(tmp_path):
    c = duck(str(tmp_path / "t.duckdb"))
    yield c
    c.close()


def make_event(source="web", type_="click", user="u1", value=1.0, minutes_ago=1, eid=None):
    return {
        "event_id": str(eid or uuid.uuid4()),
        "source": source,
        "type": type_,
        "ts": (datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)).isoformat(),
        "user_id": user,
        "value": value,
    }
