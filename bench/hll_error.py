"""Distinct-count error by cardinality: DuckDB approx_count_distinct vs Redis HyperLogLog, same data."""
import statistics

import duckdb
import redis

from common import save

d = duckdb.connect()
r = redis.Redis.from_url("redis://localhost:6379/12", decode_responses=True)
out = []
for card in [100, 1_000, 10_000, 100_000, 1_000_000]:
    errs = {"duckdb": [], "redis": []}
    for seed in range(10):
        n = max(card * 5, 100_000)
        d.execute(f"SELECT setseed({(seed + 1) / 20})")
        d.execute(f"CREATE OR REPLACE TABLE t AS SELECT 's{seed}_u' || CAST(floor(random() * {card}) AS BIGINT) u FROM range({n})")
        approx, exact = d.execute("SELECT approx_count_distinct(u), count(DISTINCT u) FROM t").fetchone()
        users = [u for (u,) in d.execute("SELECT DISTINCT u FROM t").fetchall()]
        r.delete("h")
        for i in range(0, len(users), 10_000):
            r.pfadd("h", *users[i:i + 10_000])
        errs["duckdb"].append(abs(approx - exact) / exact)
        errs["redis"].append(abs(r.pfcount("h") - exact) / exact)
    row = {"cardinality": card}
    for k, v in errs.items():
        row[k] = {"mean_abs_rel_error": statistics.mean(v), "max_abs_rel_error": max(v)}
    out.append(row)
    print(f"{card:>9,}  duckdb mean {row['duckdb']['mean_abs_rel_error']*100:5.2f}% max {row['duckdb']['max_abs_rel_error']*100:5.2f}%"
          f"   redis mean {row['redis']['mean_abs_rel_error']*100:5.2f}% max {row['redis']['max_abs_rel_error']*100:5.2f}%", flush=True)
r.delete("h")
save("hll_error.json", out)
