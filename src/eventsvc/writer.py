"""Batch writer: Redis Stream consumer group -> DuckDB.

Delivery is at-least-once: entries are XACKed only after the batch they belong to has
committed. Writes are idempotent (`INSERT OR IGNORE` on the event_id primary key), so a
replay after a crash, or a client retrying a batch, never produces duplicate rows.
"""
import logging
import threading
import time

import duckdb
import pandas as pd
import redis

from .config import settings

log = logging.getLogger("writer")
HLL_TTL_S = 7 * 24 * 3600


def hll_key(source: str, minute: str) -> str:
    return f"hll:{source}:{minute}"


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
        # Hand DuckDB the raw JSON strings and parse them once, in bulk, into a staging table that both
        # the insert and the HyperLogLog update read from (v1 parsed per event in Python: ~44k events/s).
        df = pd.DataFrame({"e": [f["e"] for _, f in entries], "accepted_ms": [int(f["at"]) for _, f in entries]})
        with self.lock:
            self.con.execute("BEGIN")
            self.con.execute("""
                CREATE OR REPLACE TEMP TABLE staged AS
                SELECT CAST(j->>'event_id' AS UUID) AS event_id, j->>'source' AS source, j->>'type' AS type,
                       CAST(j->>'ts' AS TIMESTAMPTZ) AS ts, j->>'user_id' AS user_id, CAST(j->>'value' AS DOUBLE) AS value,
                       NULLIF(j->'props', 'null'::JSON) AS props,
                       make_timestamptz(accepted_ms * 1000) AS accepted_at, now() AS ingested_at
                FROM (SELECT CAST(e AS JSON) j, accepted_ms FROM df)""")
            inserted = self.con.execute("INSERT OR IGNORE INTO events SELECT * FROM staged").fetchone()[0]
            groups = self.con.execute(
                "SELECT source, strftime(timezone('UTC', time_bucket(INTERVAL '1 minute', ts)), '%Y%m%d%H%M'), "
                "list(DISTINCT user_id) FROM staged GROUP BY ALL").fetchall()
            self.con.execute("COMMIT")
        self._update_hll(groups)
        # Ack only after commit. A crash between COMMIT and XACK replays the batch; INSERT OR IGNORE absorbs it,
        # and PFADD is idempotent, so the sketches are not inflated either.
        self.r.xack(self.stream, self.group, *[i for i, _ in entries])
        self.r.xdel(self.stream, *[i for i, _ in entries])
        self.rows_written += inserted
        self.batches += 1
        return inserted

    def _update_hll(self, groups: list[tuple[str, str, list[str]]]) -> None:
        """Per-source, per-minute Redis HyperLogLogs of user_id (0.81% std error vs DuckDB's coarser sketch)."""
        p = self.r.pipeline(transaction=False)
        for source, minute, users in groups:
            key = hll_key(source, minute)
            p.pfadd(key, *users)
            p.expire(key, HLL_TTL_S)
        p.execute()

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
