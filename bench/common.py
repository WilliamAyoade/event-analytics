import json
import os
import statistics
import time
import uuid
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

RESULTS = os.path.join(os.path.dirname(__file__), "..", "results")
TYPES = ["click", "view", "scroll", "purchase", "signup", "share", "search", "error"]
SOURCES = ["web", "ios", "android", "partner-api"]


def synth(n: int, users: int = 200_000, hours: int = 24, seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    end = datetime(2026, 9, 30, tzinfo=timezone.utc)
    ts = pd.to_datetime(end.timestamp() - rng.uniform(0, hours * 3600, n), unit="s", utc=True)
    type_p = np.array([30, 35, 15, 3, 1, 4, 10, 2], dtype=float); type_p /= type_p.sum()
    return pd.DataFrame({
        "event_id": [str(uuid.UUID(bytes=b[i:i + 16], version=4)) for b in [rng.bytes(16 * n)] for i in range(0, 16 * n, 16)],
        "source": rng.choice(SOURCES, n, p=[.5, .2, .2, .1]),
        "type": rng.choice(TYPES, n, p=type_p),
        "ts": ts,
        "user_id": "u" + pd.Series(rng.zipf(1.3, n) % users).astype(str),
        "value": np.round(rng.lognormal(3, 1, n), 2),
    })


def timed(fn, runs: int = 5, warmup: int = 1) -> dict:
    for _ in range(warmup):
        fn()
    xs = []
    for _ in range(runs):
        t = time.perf_counter(); fn(); xs.append(time.perf_counter() - t)
    return {"mean_s": statistics.mean(xs), "std_s": statistics.stdev(xs) if len(xs) > 1 else 0.0, "runs": runs}


def save(name: str, obj) -> None:
    os.makedirs(RESULTS, exist_ok=True)
    with open(os.path.join(RESULTS, name), "w") as f:
        json.dump(obj, f, indent=2, default=str)


WINDOW_END = datetime(2026, 9, 30, tzinfo=timezone.utc)
WINDOW_START = WINDOW_END - timedelta(hours=24)
