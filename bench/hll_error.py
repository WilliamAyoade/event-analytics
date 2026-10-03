"""Relative error of DuckDB approx_count_distinct vs exact count, across cardinalities."""
import statistics

import duckdb

from common import save

d = duckdb.connect()
out = []
for card in [100, 1_000, 10_000, 100_000, 1_000_000]:
    errs = []
    for seed in range(10):
        n = max(card * 5, 100_000)
        d.execute(f"SELECT setseed({(seed + 1) / 10})")
        approx, exact = d.execute(
            f"WITH t AS (SELECT 's{seed}_u' || CAST(floor(random() * {card}) AS BIGINT) u FROM range({n})) "
            "SELECT approx_count_distinct(u), count(DISTINCT u) FROM t").fetchone()
        errs.append(abs(approx - exact) / exact)
    row = {"cardinality": card, "mean_abs_rel_error": statistics.mean(errs), "max_abs_rel_error": max(errs)}
    out.append(row)
    print(f"{card:>9,}  mean {row['mean_abs_rel_error']*100:5.2f}%  max {row['max_abs_rel_error']*100:5.2f}%")
save("hll_error.json", out)
