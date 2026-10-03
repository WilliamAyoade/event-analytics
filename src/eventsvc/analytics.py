"""Analytics node: owns the DuckDB file, runs the batch writer in a background thread,
and serves aggregate queries. DuckDB allows a single writing process, so the writer and
the query API live together here while ingest stays stateless and horizontally scalable.
"""
import threading
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Literal

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware

from .config import settings
from .stores import duck, redis_client
from .writer import BatchWriter, hll_key

state: dict = {}


@asynccontextmanager
async def lifespan(_: FastAPI):
    con = duck()
    w = BatchWriter(redis_client(), con)
    t = threading.Thread(target=w.run, daemon=True)
    t.start()
    state.update(con=con, writer=w)
    yield
    w.stop()
    t.join(timeout=5)
    con.close()


app = FastAPI(title="event analytics", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET"])


def q(sql: str, params: list) -> list[tuple]:
    cur = state["con"].cursor()          # per-request cursor; DuckDB MVCC gives a consistent snapshot
    return cur.execute(sql, params).fetchall()


def window(start: datetime | None, end: datetime | None) -> tuple[datetime, datetime]:
    end = end or datetime.now(timezone.utc)
    return start or end - timedelta(hours=1), end


def filters(source: str | None, type_: str | None) -> tuple[str, list]:
    sql, p = "", []
    if source:
        sql += " AND source = ?"; p.append(source)
    if type_:
        sql += " AND type = ?"; p.append(type_)
    return sql, p


@app.get("/v1/query/counts")
def counts(bucket: Literal["minute", "hour"] = "minute", source: str | None = None,
           type: str | None = None, start: datetime | None = None, end: datetime | None = None):
    s, e = window(start, end)
    f, p = filters(source, type)
    # time_bucket avoids the ICU calendar path date_trunc takes on TIMESTAMPTZ (~4x faster, results/bucket_opt.json)
    rows = q(f"SELECT time_bucket(INTERVAL '1 {bucket}', ts) b, count(*) FROM events "
             f"WHERE ts >= ? AND ts < ?{f} GROUP BY b ORDER BY b", [s, e, *p])
    return [{"bucket": b.isoformat(), "count": c} for b, c in rows]


@app.get("/v1/query/top")
def top(dim: Literal["type", "source"] = "type", k: int = Query(10, ge=1, le=100),
        start: datetime | None = None, end: datetime | None = None):
    s, e = window(start, end)
    rows = q(f"SELECT {dim}, count(*) c FROM events WHERE ts >= ? AND ts < ? "
             f"GROUP BY {dim} ORDER BY c DESC LIMIT ?", [s, e, k])
    return [{dim: d, "count": c} for d, c in rows]


def redis_hll_uniques(source: str | None, s: datetime, e: datetime) -> int:
    """Merge the per-minute HyperLogLogs covering [s, e). Minute granularity: partial edge minutes count whole."""
    r = state["writer"].r
    sources = [source] if source else [x for (x,) in q("SELECT DISTINCT source FROM events", [])]
    minute, keys = s.replace(second=0, microsecond=0), []
    while minute < e:
        keys += [hll_key(src, minute.strftime("%Y%m%d%H%M")) for src in sources]
        minute += timedelta(minutes=1)
    if not keys:
        return 0
    if len(keys) <= 5000:                          # PFCOUNT over many keys returns the merged cardinality
        return r.pfcount(*keys)
    tmp = f"hll:tmp:{uuid.uuid4().hex}"            # very wide windows: merge in chunks into a temp key
    for i in range(0, len(keys), 5000):
        r.pfmerge(tmp, tmp, *keys[i:i + 5000])
    total = r.pfcount(tmp)
    r.delete(tmp)
    return total


@app.get("/v1/query/uniques")
def uniques(source: str | None = None, type: str | None = None, exact: bool = False,
            method: Literal["redis_hll", "duckdb_hll"] = "redis_hll",
            start: datetime | None = None, end: datetime | None = None):
    s, e = window(start, end)
    f, p = filters(source, type)
    if method == "redis_hll" and type is None:
        approx = redis_hll_uniques(source, s, e)
    else:                                          # per-type sketches are not kept; fall back to DuckDB
        method = "duckdb_hll"
        approx = q(f"SELECT approx_count_distinct(user_id) FROM events WHERE ts >= ? AND ts < ?{f}", [s, e, *p])[0][0]
    out = {"approx_unique_users": approx, "method": method}
    if exact:
        ex = q(f"SELECT count(DISTINCT user_id) FROM events WHERE ts >= ? AND ts < ?{f}", [s, e, *p])[0][0]
        out.update(exact_unique_users=ex, relative_error=(approx - ex) / ex if ex else 0.0)
    return out


@app.get("/v1/query/percentiles")
def percentiles(type: str | None = None, source: str | None = None,
                start: datetime | None = None, end: datetime | None = None):
    s, e = window(start, end)
    f, p = filters(source, type)
    row = q(f"SELECT quantile_cont(value, 0.5), quantile_cont(value, 0.95), quantile_cont(value, 0.99), "
            f"count(value) FROM events WHERE ts >= ? AND ts < ? AND value IS NOT NULL{f}", [s, e, *p])[0]
    return {"p50": row[0], "p95": row[1], "p99": row[2], "n": row[3]}


@app.get("/v1/health")
def health():
    w: BatchWriter = state["writer"]
    r = w.r
    pending = r.xpending(settings.stream, settings.group)["pending"]
    return {"rows_written": w.rows_written, "batches": w.batches,
            "stream_len": r.xlen(settings.stream), "pending": pending}
