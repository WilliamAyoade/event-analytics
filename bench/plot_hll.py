"""Draw results/hll_error.png from results/hll_error.json (written by bench/hll_error.py)."""

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULTS = Path(__file__).resolve().parents[1] / "results"


def main() -> None:
    rows = json.loads((RESULTS / "hll_error.json").read_text())
    n = [r["cardinality"] for r in rows]
    fig, ax = plt.subplots(figsize=(7.5, 3.6))
    for key, name, color in [("duckdb", "DuckDB approx_count_distinct", "#f47230"), ("redis", "Redis HyperLogLog", "#257de0")]:
        mean = [r[key]["mean_abs_rel_error"] * 100 for r in rows]
        worst = [r[key]["max_abs_rel_error"] * 100 for r in rows]
        ax.fill_between(n, mean, worst, color=color, alpha=0.15, linewidth=0)
        ax.plot(n, mean, color=color, marker="o", linewidth=2, label=f"{name} (band: up to worst trial)")
    ax.set_xscale("log")
    ax.set_xlabel("Distinct users")
    ax.set_ylabel("Count error (%)")
    ax.set_title("Unique-user count error, 10 trials per size", loc="left", fontsize=11)
    ax.legend(frameon=False, fontsize=9, loc="upper right")
    ax.set_ylim(0, 30)
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", color="#e6e6e6", linewidth=0.6)
    fig.tight_layout()
    fig.savefig(RESULTS / "hll_error.png", dpi=150)
    print(RESULTS / "hll_error.png")


if __name__ == "__main__":
    main()
