# event-analytics

A streaming service that collects user activity events from apps and makes them queryable within seconds.

**Python · FastAPI · Redis Streams · DuckDB · PostgreSQL · TypeScript**

- **No event lost or stored twice** when the writer is killed mid-stream
- **79% higher writer throughput** after profiling found the bottleneck
- **Queryable in 43 ms** (median) at about 25,700 events/s
- **Unique-user counts under 0.7% average error** with Redis HyperLogLogs, vs 6–11% for DuckDB's built-in estimate

![dashboard](results/dashboard.png)

## Run it

```bash
pip install -e '.[dev]'
./scripts/dev_services.sh   # local Redis and PostgreSQL
python -m pytest            # 16 tests, including the crash test
```

<details>
<summary>Start the full service and dashboard</summary>

```bash
PYTHONPATH=src python -c "from eventsvc.stores import pg, register_source; register_source(pg(), 'web', 'dev-key')"
PYTHONPATH=src uvicorn eventsvc.ingest:app --port 8001 --workers 4
PYTHONPATH=src uvicorn eventsvc.analytics:app --port 8002
(cd dashboard && npm install && npm run build && python -m http.server 8080)   # open localhost:8080
python bench/store_compare.py && python bench/hll_error.py && python bench/writer_sweep.py && python bench/load_test.py
```

</details>

---

## How it works

![Event pipeline architecture](results/diagram_architecture.png)

- **A stream between ingest and storage,** so a slow or restarting writer never slows down the apps sending events.
- **No loss, no duplicates:** the writer acknowledges events only after DuckDB commits them. After a crash, unacknowledged events are redelivered, and the `event_id` primary key drops any repeats. The crash test kills a real writer with SIGKILL, restarts it, and compares every stored ID with every ID sent.
- **Writer and query API share one process,** because DuckDB allows one writer per file.

## Results

One 16-core Linux machine, load generator on the same box. Raw data in `results/`, scripts in `bench/`.

**Writer throughput:**

![Writer throughput by batch size](results/writer_sweep.png)

Profiling showed 73% of writer time in redis-py's pure-Python reply parser. Switching to `hiredis` was the biggest win.

**End to end (4 ingest workers, 500-event batches, 20 s):**

| Clients | Events/s | Queryable, p50 / p99 | Stored = sent |
|---|---:|---|---|
| 4 | 25,715 | 43 / 244 ms | 515,500 / 515,500 |
| 32 | 40,222 | 4.9 / 8.1 s | 813,000 / 813,000 |

At 32 clients the single writer falls behind, and the stream holds the backlog: queries wait longer, but nothing is lost.

**DuckDB vs PostgreSQL, 2M rows:**

![DuckDB vs PostgreSQL query times](results/store_compare.png)

DuckDB was 4x faster on top event types, 17x on percentiles and 31x on exact unique users. Counts per minute were close (487 vs 652 ms) until switching `date_trunc` to `time_bucket` cut DuckDB's time to 124 ms (measured separately, `results/bucket_opt.json`).

**Unique-user counts:**

![Unique-user count error](results/hll_error.png)

Keeping the HyperLogLogs costs 14–20% of writer throughput.

## Limitations

- **One writer process** caps storage throughput. Next step: shard by source across several DuckDB files, or move to ClickHouse.
- **Unique counts are per minute,** so a window that starts mid-minute counts the edge minutes whole.
- **Benchmarks share a machine** with the load generator: compare versions, don't plan capacity from them.

## Layout

```
src/eventsvc/   ingest API, batch writer, analytics API, stores
dashboard/      TypeScript dashboard
bench/          benchmarks and load test
tests/          validation, rate limiting, idempotency, crash recovery
results/        benchmark outputs and charts
```

MIT License.
