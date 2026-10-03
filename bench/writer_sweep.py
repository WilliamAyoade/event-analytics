"""Writer throughput vs batch size: preload the stream, time a full drain into DuckDB."""
import json
import os
import statistics
import sys
import tempfile
import time

import redis

sys.path.insert(0, "src")
from common import save, synth  # noqa: E402
from eventsvc.stores import duck  # noqa: E402
from eventsvc.writer import BatchWriter  # noqa: E402

N = 100_000
r = redis.Redis.from_url("redis://localhost:6379/14", decode_responses=True)
SPREAD_H = float(os.getenv("SPREAD_HOURS", "24"))
df = synth(N, hours=SPREAD_H)
df["ts"] = df["ts"].map(lambda t: t.isoformat())
payloads = [json.dumps(rec) for rec in df.to_dict("records")]


def preload(stream):
    r.delete(stream)
    for i in range(0, N, 5000):
        p = r.pipeline(transaction=False)
        for s in payloads[i:i + 5000]:
            p.xadd(stream, {"e": s, "at": str(int(time.time() * 1000))})
        p.execute()


out = []
for bs in [100, 500, 1000, 2000, 5000, 10000]:
    rates = []
    for run in range(5):
        stream = f"sweep-{bs}-{run}"
        preload(stream)
        with tempfile.TemporaryDirectory() as td:
            con = duck(f"{td}/w.duckdb")
            w = BatchWriter(r, con, stream=stream, group="g", batch_size=bs, flush_ms=50)
            t = time.perf_counter()
            while w.rows_written < N:
                w.write(w._read_batch())
            rates.append(N / (time.perf_counter() - t))
            con.close()
        r.delete(stream)
    row = {"batch_size": bs, "events_per_s_mean": statistics.mean(rates), "events_per_s_std": statistics.stdev(rates)}
    out.append(row)
    print(f"batch {bs:>6}: {row['events_per_s_mean']:>10,.0f} ± {row['events_per_s_std']:,.0f} events/s", flush=True)
save(f"writer_sweep_spread{SPREAD_H:g}h.json", out)  # renamed per version in results/
