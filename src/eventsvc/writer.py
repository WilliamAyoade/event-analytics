"""Batch writer: Redis Stream consumer group -> DuckDB.

Delivery is at-least-once: entries are XACKed only after the batch they belong to has
committed. Writes are idempotent (`INSERT OR IGNORE` on the event_id primary key), so a
replay after a crash, or a client retrying a batch, never produces duplicate rows.
"""
import json
import logging
import threading
import time
from datetime import datetime, timezone

import duckdb
import pandas as pd
import redis

from .config import settings

log = logging.getLogger("writer")
COLUMNS = ["event_id", "source", "type", "ts", "user_id", "value", "props", "accepted_at", "ingested_at"]


def ensure_group(r: redis.Redis, stream: str, group: str) -> None:
    try:
        r.xgroup_create(stream, group, id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


class BatchWriter:
    def __init__(self, r: redis.Redis, con: duckdb.DuckDBPyConnection, consumer: str = "writer-1",
                 stream: str = settings.stream, group: str = settings.group,
                 batch_size: int = settings.batch_size, flush_ms: int = settings.flush_ms,
                 reclaim_idle_ms: int = 30_000):
        self.r, self.con, self.consumer = r, con, consumer
        self.stream, self.group = stream, group
        self.batch_size, self.flush_ms, self.reclaim_idle_ms = batch_size, flush_ms, reclaim_idle_ms
        self.lock = threading.Lock()          # serialises DuckDB writes vs. query cursors
        self._stop = threading.Event()
        self.rows_written = 0
        self.batches = 0
        ensure_group(r, stream, group)

    # -- reading -------------------------------------------------------------------------
    def _recover(self) -> list[tuple[str, dict]]:
        """Entries delivered to us before a crash but never acked, plus stale ones from dead consumers."""
        out: list[tuple[str, dict]] = []
        start = "0"
        while True:
            resp = self.r.xreadgroup(self.group, self.consumer, {self.stream: start}, count=self.batch_size)
            entries = resp[0][1] if resp else []
            entries = [(i, f) for i, f in entries if f]
            if not entries:
                break
            out.extend(entries)
            start = entries[-1][0]
        cursor = "0-0"
        while True:
            cursor, claimed, *_ = self.r.xautoclaim(self.stream, self.group, self.consumer,
                                                    self.reclaim_idle_ms, start_id=cursor, count=1000)
            out.extend((i, f) for i, f in claimed if f)
            if cursor == "0-0":
                break
        return out

    def _read_batch(self) -> list[tuple[str, dict]]:
        batch: list[tuple[str, dict]] = []
        deadline = time.monotonic() + self.flush_ms / 1000
        while len(batch) < self.batch_size and not self._stop.is_set():
            remaining_ms = int((deadline - time.monotonic()) * 1000)
            if remaining_ms <= 0:
                break
            resp = self.r.xreadgroup(self.group, self.consumer, {self.stream: ">"},
                                     count=self.batch_size - len(batch), block=remaining_ms)
            if resp:
                batch.extend(resp[0][1])
        return batch

    # -- writing -------------------------------------------------------------------------
    def write(self, entries: list[tuple[str, dict]]) -> int:
        if not entries:
            return 0
        now = datetime.now(timezone.utc)
        rows = []
        for _, fields in entries:
            e = json.loads(fields["e"])
            rows.append((e["event_id"], e["source"], e["type"], e["ts"], e["user_id"], e.get("value"),
                         json.dumps(e["props"]) if e.get("props") is not None else None,
                         datetime.fromtimestamp(int(fields["at"]) / 1000, timezone.utc), now))
        df = pd.DataFrame(rows, columns=COLUMNS)
        df["ts"] = pd.to_datetime(df["ts"], utc=True, format="ISO8601")
        with self.lock:
            before = self.con.execute("SELECT count(*) FROM events").fetchone()[0]
            self.con.execute("BEGIN")
            self.con.execute(
                "INSERT OR IGNORE INTO events SELECT CAST(event_id AS UUID), source, type, ts, user_id, "
                "value, CAST(props AS JSON), accepted_at, ingested_at FROM df")
            self.con.execute("COMMIT")
            inserted = self.con.execute("SELECT count(*) FROM events").fetchone()[0] - before
        # Ack only after commit. A crash between COMMIT and XACK replays the batch; INSERT OR IGNORE absorbs it.
        self.r.xack(self.stream, self.group, *[i for i, _ in entries])
        self.r.xdel(self.stream, *[i for i, _ in entries])
        self.rows_written += inserted
        self.batches += 1
        return inserted

    def run(self) -> None:
        recovered = self._recover()
        for i in range(0, len(recovered), self.batch_size):
            self.write(recovered[i:i + self.batch_size])
        if recovered:
            log.info("recovered %d pending entries", len(recovered))
        while not self._stop.is_set():
            try:
                self.write(self._read_batch())
            except redis.ConnectionError:
                time.sleep(0.5)

    def stop(self) -> None:
        self._stop.set()


def main() -> None:
    import argparse
    from .stores import duck, redis_client
    ap = argparse.ArgumentParser(description="Standalone batch writer")
    ap.add_argument("--consumer", default="writer-1")
    ap.add_argument("--duckdb", default=settings.duckdb_path)
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO)
    BatchWriter(redis_client(), duck(a.duckdb), consumer=a.consumer).run()


if __name__ == "__main__":
    main()
