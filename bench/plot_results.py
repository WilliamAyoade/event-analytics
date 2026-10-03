"""Render charts from results/*.json."""
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

R = os.path.join(os.path.dirname(__file__), "..", "results")
load = lambda n: json.load(open(os.path.join(R, n)))  # noqa: E731

# Writer throughput vs batch size, three iterations
fig, ax = plt.subplots(figsize=(7, 4.2))
for name, label in [("writer_sweep_v1_python_parse.json", "v1: json.loads in Python"),
                    ("writer_sweep_v2_duckdb_parse.json", "v2: JSON parsed by DuckDB"),
                    ("writer_sweep_v3_hiredis.json", "v3: + hiredis reply parser")]:
    d = load(name)
    ax.errorbar([x["batch_size"] for x in d], [x["events_per_s_mean"] / 1000 for x in d],
                yerr=[x["events_per_s_std"] / 1000 for x in d], marker="o", capsize=3, label=label)
ax.set_xscale("log"); ax.set_xlabel("batch size (events)"); ax.set_ylabel("writer throughput (k events/s)")
ax.set_title("Batch writer throughput, 100k events, mean ± sd of 5 runs"); ax.grid(alpha=.3); ax.legend()
fig.tight_layout(); fig.savefig(os.path.join(R, "writer_sweep.png"), dpi=150)

# DuckDB vs PostgreSQL
d = load("store_compare.json")
names = list(d["queries"])
fig, ax = plt.subplots(figsize=(7, 4.2))
xs = range(len(names))
for off, store in [(-0.2, "duckdb"), (0.2, "postgres")]:
    ax.bar([x + off for x in xs], [d["queries"][n][store]["mean_s"] * 1000 for n in names], 0.4,
           yerr=[d["queries"][n][store]["std_s"] * 1000 for n in names], capsize=3, label=store)
ax.set_xticks(list(xs)); ax.set_xticklabels([n.replace("_", "\n") for n in names], fontsize=8)
ax.set_yscale("log"); ax.set_ylabel("query time (ms, log)"); ax.legend()
ax.set_title(f"Same queries, {d['rows']:,} rows, 24h window, mean ± sd of 5 runs")
fig.tight_layout(); fig.savefig(os.path.join(R, "store_compare.png"), dpi=150)
print("ok")
