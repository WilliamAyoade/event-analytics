"""Same aggregate queries on DuckDB (columnar) vs PostgreSQL (row store, B-tree on ts)."""
import io
import sys

import duckdb
import psycopg

from common import WINDOW_END, WINDOW_START, save, synth, timed

N = int(sys.argv[1]) if len(sys.argv) > 1 else 2_000_000
PG = "postgresql://postgres@localhost:5432/events"

QUERIES = {
    "per_minute_counts": "SELECT date_trunc('minute', ts) b, count(*) FROM bench_events WHERE ts >= {s} AND ts < {e} GROUP BY b ORDER BY b",
    "top_types": "SELECT type, count(*) c FROM bench_events WHERE ts >= {s} AND ts < {e} GROUP BY type ORDER BY c DESC LIMIT 10",
    "exact_uniques_by_source": "SELECT source, count(DISTINCT user_id) FROM bench_events WHERE ts >= {s} AND ts < {e} GROUP BY source",
    "p95_value_by_type": "SELECT type, {p95} FROM bench_events WHERE ts >= {s} AND ts < {e} GROUP BY type",
}

df = synth(N)
print(f"generated {N:,} rows", flush=True)

d = duckdb.connect(":memory:")
d.execute("CREATE TABLE bench_events AS SELECT * FROM df")

p = psycopg.connect(PG, autocommit=True)
p.execute("DROP TABLE IF EXISTS bench_events")
p.execute("CREATE TABLE bench_events (event_id uuid PRIMARY KEY, source text, type text, ts timestamptz, user_id text, value double precision)")
buf = io.StringIO(); df.to_csv(buf, index=False, header=False); buf.seek(0)
with p.cursor().copy("COPY bench_events FROM STDIN WITH (FORMAT csv)") as cp:
    cp.write(buf.getvalue())
p.execute("CREATE INDEX ON bench_events (ts)")
p.execute("VACUUM ANALYZE bench_events")
print("loaded both stores", flush=True)

s, e = WINDOW_START.isoformat(), WINDOW_END.isoformat()
out = {"rows": N, "queries": {}}
for name, tmpl in QUERIES.items():
    dq = tmpl.format(s=f"'{s}'::TIMESTAMPTZ", e=f"'{e}'::TIMESTAMPTZ", p95="quantile_cont(value, 0.95)")
    pq = tmpl.format(s=f"'{s}'::timestamptz", e=f"'{e}'::timestamptz", p95="percentile_cont(0.95) WITHIN GROUP (ORDER BY value)")
    rd = timed(lambda: d.execute(dq).fetchall())
    rp = timed(lambda: p.execute(pq).fetchall())
    out["queries"][name] = {"duckdb": rd, "postgres": rp, "speedup": rp["mean_s"] / rd["mean_s"]}
    print(f"{name:26s} duckdb {rd['mean_s']*1000:8.1f}±{rd['std_s']*1000:.1f} ms   "
          f"postgres {rp['mean_s']*1000:8.1f}±{rp['std_s']*1000:.1f} ms   x{out['queries'][name]['speedup']:.1f}", flush=True)
p.execute("DROP TABLE bench_events")
save("store_compare.json", out)
