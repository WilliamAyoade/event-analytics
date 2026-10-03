import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    redis_url: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    pg_dsn: str = os.getenv("PG_DSN", "postgresql://postgres@localhost:5432/events")
    duckdb_path: str = os.getenv("DUCKDB_PATH", "data/events.duckdb")
    stream: str = os.getenv("STREAM", "events")
    group: str = os.getenv("GROUP", "writers")
    batch_size: int = int(os.getenv("BATCH_SIZE", "2000"))
    flush_ms: int = int(os.getenv("FLUSH_MS", "200"))
    rate_capacity: int = int(os.getenv("RATE_CAPACITY", "50000"))
    rate_refill_per_s: float = float(os.getenv("RATE_REFILL_PER_S", "20000"))


settings = Settings()
