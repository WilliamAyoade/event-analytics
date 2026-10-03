import json
import os
import signal
import subprocess
import sys
import time
import uuid

from conftest import make_event
from eventsvc.writer import BatchWriter


def push(r, stream, events):
    p = r.pipeline(transaction=False)
    for e in events:
        p.xadd(stream, {"e": json.dumps(e), "at": str(int(time.time() * 1000))})
    p.execute()


def drain(w):
    w.write(w._recover())
    while True:
        b = w._read_batch()
        if not b:
            return
        w.write(b)


def ids(con):
    return {str(x[0]) for x in con.execute("SELECT event_id FROM events").fetchall()}


def test_batches_and_acks(r, stream, con):
    events = [make_event() for _ in range(2500)]
    push(r, stream, events)
    w = BatchWriter(r, con, stream=stream, group="g", batch_size=1000, flush_ms=50)
    drain(w)
    assert ids(con) == {e["event_id"] for e in events}
    assert w.batches == 3
    assert r.xpending(stream, "g")["pending"] == 0


def test_duplicate_submission_is_idempotent(r, stream, con):
    events = [make_event() for _ in range(300)]
    push(r, stream, events)
    push(r, stream, events)                      # client retried the whole batch
    w = BatchWriter(r, con, stream=stream, group="g", batch_size=1000, flush_ms=50)
    drain(w)
    assert con.execute("SELECT count(*) FROM events").fetchone()[0] == 300


def test_unacked_entries_replayed_after_crash(r, stream, con):
    events = [make_event() for _ in range(500)]
    push(r, stream, events)
    w = BatchWriter(r, con, stream=stream, group="g", batch_size=200, flush_ms=50)
    batch = w._read_batch()                      # delivered but never written/acked: simulated crash
    assert len(batch) == 200 and r.xpending(stream, "g")["pending"] == 200
    w2 = BatchWriter(r, con, stream=stream, group="g", batch_size=200, flush_ms=50)
    drain(w2)
    assert ids(con) == {e["event_id"] for e in events}


def test_sigkill_mid_stream_loses_nothing(r, stream, tmp_path):
    """Kill a real writer process with SIGKILL while it is writing, restart it, compare ID sets."""
    db = str(tmp_path / "crash.duckdb")
    env = {**os.environ, "REDIS_URL": "redis://localhost:6379/15", "STREAM": stream, "GROUP": "g",
           "BATCH_SIZE": "500", "FLUSH_MS": "20", "PYTHONPATH": "src"}
    events = [make_event(eid=uuid.uuid4()) for _ in range(20_000)]
    cmd = [sys.executable, "-m", "eventsvc.writer", "--duckdb", db]
    proc = subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for i in range(0, len(events), 1000):        # produce while the writer is consuming
        push(r, stream, events[i:i + 1000])
        time.sleep(0.01)
    time.sleep(0.3)
    proc.send_signal(signal.SIGKILL)
    proc.wait()
    left = r.xlen(stream)
    assert 0 < left < len(events), "kill must land mid-stream for this test to mean anything"
    proc = subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    deadline = time.time() + 60
    while time.time() < deadline and (r.xpending(stream, "g")["pending"] or r.xlen(stream)):
        time.sleep(0.2)
    proc.send_signal(signal.SIGTERM)
    proc.wait()
    import duckdb
    c = duckdb.connect(db, read_only=True)
    stored = [str(x[0]) for x in c.execute("SELECT event_id FROM events").fetchall()]
    assert len(stored) == len(set(stored))                       # exactly once
    assert set(stored) == {str(e["event_id"]) for e in events}   # nothing lost


def test_fields_round_trip(r, stream, con):
    e = make_event(value=None)
    e["ts"] = "2026-09-30T08:15:00-07:00"            # non-UTC offset must be normalised
    e["props"] = {"page": "/pricing", "nested": {"ab": [1, 2]}}
    e2 = make_event(value=3.5)                        # no props key at all
    push(r, stream, [e, e2])
    w = BatchWriter(r, con, stream=stream, group="g", batch_size=10, flush_ms=50)
    drain(w)
    row = con.execute("SELECT epoch(ts), value, props->>'$.page', props->'$.nested.ab'->>0 "
                      "FROM events WHERE event_id = ?", [e["event_id"]]).fetchone()
    assert row[0] == 1790781300                       # 2026-09-30T15:15:00Z
    assert row[1] is None and row[2] == "/pricing" and row[3] == "1"
    row2 = con.execute("SELECT value, props FROM events WHERE event_id = ?", [e2["event_id"]]).fetchone()
    assert row2 == (3.5, None)


def test_redis_hll_tracks_uniques_and_ignores_replays(r, stream, con):
    from eventsvc.writer import hll_key
    events = [make_event(user=f"u{i % 3000}", minutes_ago=0) for i in range(9000)]
    for e in events:
        e["ts"] = "2026-09-30T12:00:30+00:00"
    push(r, stream, events)
    push(r, stream, events[:2000])                 # replayed duplicates must not inflate the sketch
    w = BatchWriter(r, con, stream=stream, group="g", batch_size=1000, flush_ms=50)
    drain(w)
    est = r.pfcount(hll_key("web", "202609301200"))
    assert abs(est - 3000) / 3000 < 0.03
