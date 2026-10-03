# event-analytics

A small streaming analytics service: clients POST batches of JSON events, the ingest API validates and
rate-limits them and appends them to a Redis Stream, a batch writer moves them into DuckDB, and an
analytics API answers time-windowed aggregate queries. A TypeScript dashboard polls it.

```
clients ──POST /v1/events──▶ ingest API (FastAPI, stateless, N workers)
                               │  validate · API key (PostgreSQL) · token bucket (Redis Lua)
                               ▼
                         Redis Stream ──consumer group──▶ batch writer ──▶ DuckDB (columnar)
                                                              │
                                                              └─▶ Redis HyperLogLogs (per source, per minute)
                                                                        ▲
dashboard (TypeScript) ──GET /v1/query/*──▶ analytics API ──────────────┘ + DuckDB queries
```

![dashboard](results/dashboard.png)

## Design

**Why a stream between ingest and storage.** The ingest API never touches the analytics store, so a slow
flush or a restarting writer cannot back-pressure clients. Ingest is stateless and scales by adding workers.

**Delivery semantics: at-least-once delivery, exactly-once storage.** The writer reads through a consumer
group and `XACK`s entries only after the DuckDB transaction that contains them commits. A crash before
the ack means the batch is redelivered; `INSERT OR IGNORE` on the `event_id` primary key absorbs the
replay, and `PFADD` is idempotent, so the unique-user sketches are not inflated either. On startup the
writer re-reads its own pending entries and `XAUTOCLAIM`s stale ones from dead consumers.
`tests/test_writer.py::test_sigkill_mid_stream_loses_nothing` SIGKILLs a real writer process mid-stream
(the test asserts the kill landed with work outstanding), restarts it, and compares the full set of stored
IDs against the set submitted.

**Why DuckDB owns its own process.** DuckDB allows one writing process per file, so the writer and the
query API live together in the analytics node and share a connection (one cursor per request).

**Unique users.** DuckDB's `approx_count_distinct` turned out to be too coarse (below). The writer keeps a
Redis HyperLogLog per source per minute, and a query merges the minutes in its window with one `PFCOUNT`.

## Results

All numbers measured on one 16-core Linux machine with the load generator running on the same box.
Raw data is in `results/`; scripts are in `bench/`.

**Same aggregate queries, DuckDB vs PostgreSQL (B-tree on ts), 2,000,000 rows, 24h window, ms, mean ± sd of 5 runs**

| query | DuckDB | PostgreSQL | speedup |
|---|---|---|---|
| per minute counts | 487.3 ± 12.2 | 652.0 ± 33.1 | 1.3x |
| top types | 34.0 ± 1.1 | 137.7 ± 10.3 | 4.0x |
| exact uniques by source | 55.8 ± 5.0 | 1717.9 ± 109.4 | 30.8x |
| p95 value by type | 64.7 ± 3.3 | 1069.5 ± 123.0 | 16.5x |

The per-minute count was the slow one. `date_trunc` on `TIMESTAMPTZ` goes through DuckDB's ICU calendar
path; switching to `time_bucket` gave the same 1,440 buckets in 124 ms instead of 487 ms
(`results/bucket_opt.json`). Integer epoch math was faster still but produced an off-by-one bucket at the
window edge, so it was not used.

**Batch writer throughput (events/s, 100k events, mean of 5 runs)** — ![writer](results/writer_sweep.png)

| batch size | v1 | v3 |
|---|---|---|
| 100 | 9.9k | 11.4k |
| 500 | 29.1k | 37.5k |
| 1,000 | 36.8k | 56.0k |
| 2,000 | 43.8k | 69.6k |
| 5,000 | 48.3k | 84.5k |
| 10,000 | 52.1k | 93.5k |

Profiling v1 showed about 73% of writer time in redis-py's pure-Python reply parser decoding
`XREADGROUP` responses; installing `hiredis` (the C parser) was the biggest single win. Moving JSON
parsing from Python into DuckDB (v2) helped less than expected, about 7%.

**Distinct-count error, 10 trials per cardinality (mean / max absolute relative error)**

| distinct users | DuckDB `approx_count_distinct` | Redis HyperLogLog |
|---|---|---|
| 100 | 6.00% / 13.0% | 0.60% / 2.0% |
| 1,000 | 10.85% / 26.7% | 0.34% / 0.9% |
| 10,000 | 6.20% / 19.0% | 0.64% / 1.5% |
| 100,000 | 9.24% / 23.0% | 0.58% / 1.0% |
| 1,000,000 | 6.08% / 20.2% | 0.54% / 1.1% |

Keeping the Redis sketches costs 14-20% of writer throughput
(57,794 → 46,449 events/s at batch 2,000,
`results/hll_writer_overhead.json`).

**End to end** (`bench/load_test.py`: ingest with 4 uvicorn workers, 500-event batches, 20 s)

| clients | accepted events/s | request p50 / p99 | accept → queryable p50 / p99 | stored = accepted |
|---|---|---|---|---|
| 4 | 25,715 | 76 / 132 ms | 43 / 244 ms | 515,500 / 515,500 |
| 32 | 40,222 | 403 / 919 ms | 4.9 / 8.1 s | 813,000 / 813,000 |

At 32 clients the single writer falls behind ingest and the stream absorbs the difference, so latency to
queryable grows while nothing is lost. The writer is the bottleneck at that load: before the hiredis change
the same run sat at 6.2 s p50, after it 1.8 s, and adding the HyperLogLog step moved it back to
4.9 s (`results/load_test_v1_saturated.json` and this table are both kept). Sharding the writer is the next step.

## Limitations

- **One writer.** DuckDB's single-writer model caps storage throughput at one process. Scaling past it
  means partitioning by source across several DuckDB files, or moving to a server columnar store such as
  ClickHouse, where the same stream/consumer-group design carries over.
- **Unique counts are per minute.** A window that starts or ends mid-minute counts the edge minutes whole,
  and per-type uniques fall back to DuckDB's coarser sketch because only per-source sketches are kept.
- **Benchmarks share one machine** with the load generator, which competes for CPU; absolute numbers
  are for comparison between versions, not capacity planning.

## Running it

```bash
pip install -e '.[dev]'
./scripts/dev_services.sh                        # local Redis + PostgreSQL (needs redis-server and postgres binaries)
PYTHONPATH=src python -c "from eventsvc.stores import pg, register_source; register_source(pg(), 'web', 'dev-key')"
PYTHONPATH=src uvicorn eventsvc.ingest:app --port 8001 --workers 4
PYTHONPATH=src uvicorn eventsvc.analytics:app --port 8002
(cd dashboard && npm install && npm run build && python -m http.server 8080)   # open :8080
python -m pytest                                  # 16 tests, including the SIGKILL crash test
python bench/store_compare.py && python bench/hll_error.py && python bench/writer_sweep.py && python bench/load_test.py
```
