# event-analytics

Streaming service that ingests user activity events and makes them queryable within seconds.

**Python · FastAPI · Redis Streams · DuckDB · PostgreSQL · TypeScript**

- **No events lost or duplicated** when the storage writer is killed mid-stream
- **79% higher write throughput** after removing a bottleneck found by profiling
- **43 ms median time to queryable** at 25,715 events/s
- **Unique-user counts within 0.7% average error** with Redis HyperLogLog, vs 6–11% for DuckDB's built-in estimate

![Live dashboard: events per minute, top event types, backlog, unique users](results/dashboard.png)

## Run it

```bash
pip install -e '.[dev]'
./scripts/dev_services.sh   # local Redis and PostgreSQL
python -m pytest            # 16 tests, including the crash test
```

<details>
<summary>Start the service and dashboard</summary>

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

- **A stream between ingest and storage:** a slow or restarting writer does not slow event producers.
- **No loss, no duplicates:** the writer acknowledges events only after DuckDB commits them. After a crash, unacknowledged events are redelivered and the `event_id` primary key rejects duplicates. The crash test kills a running writer with SIGKILL, restarts it, and compares every stored ID with every sent ID.
- **Writer and query API in one process:** DuckDB allows one writer per file.

## Results

One 16-core Linux machine; load generator on the same machine. Raw data: `results/`. Scripts: `bench/`.

**Writer throughput:**

![Writer throughput by batch size](results/writer_sweep.png)

73% of writer time was in redis-py's pure-Python reply parser. Switching to `hiredis` gave the largest gain.

**End to end (4 ingest workers, 500-event batches, 20 s):**

| Clients | Events/s | Time to queryable, p50 / p99 | Stored = sent |
|---|---:|---|---|
| 4 | 25,715 | 43 / 244 ms | 515,500 / 515,500 |
| 32 | 40,222 | 4.9 / 8.1 s | 813,000 / 813,000 |

At 32 clients the single writer falls behind and the stream holds the backlog: query latency rises; no events are lost.

**DuckDB vs PostgreSQL, 2M rows:**

![DuckDB vs PostgreSQL query times](results/store_compare.png)

DuckDB: 4x faster on top event types, 17x on percentiles, 31x on exact unique users. Per-minute counts were similar (487 vs 652 ms); replacing `date_trunc` with `time_bucket` reduced DuckDB to 124 ms (measured separately, `results/bucket_opt.json`).

**Unique-user counts:**

![Unique-user count error](results/hll_error.png)

Maintaining the HyperLogLogs costs 14–20% of writer throughput.

## Limitations

- **One writer process** limits storage throughput. Options: shard by source across DuckDB files, or move to ClickHouse.
- **Unique counts are per minute:** a window starting mid-minute counts its edge minutes in full.
- **Load generator shares the machine:** use the benchmarks to compare versions, not to plan capacity.

## Layout

```
src/eventsvc/   ingest API, batch writer, analytics API, stores
dashboard/      TypeScript dashboard
bench/          benchmarks and load test
tests/          validation, rate limiting, idempotency, crash recovery
results/        benchmark outputs and charts
```

MIT License.
