"""Stateless ingest API. Validates, rate-limits per source, appends to the Redis Stream.

It never touches the analytics store, so a slow or restarting writer cannot back-pressure clients.
"""
import time

from fastapi import Depends, FastAPI, Header, HTTPException
from pydantic import ValidationError

from .config import settings
from .models import MAX_BATCH, Event, IngestResult
from .ratelimit import TokenBucket
from .stores import pg, redis_client, source_for_key

app = FastAPI(title="event ingest")
r = redis_client()
bucket = TokenBucket(r, settings.rate_capacity, settings.rate_refill_per_s)
_pg = None
_key_cache: dict[str, str] = {}


def authed_source(x_api_key: str = Header(...)) -> str:
    global _pg
    if x_api_key in _key_cache:
        return _key_cache[x_api_key]
    _pg = _pg or pg()
    src = source_for_key(_pg, x_api_key)
    if src is None:
        raise HTTPException(401, "unknown api key")
    _key_cache[x_api_key] = src
    return src


@app.post("/v1/events", response_model=IngestResult)
def ingest(batch: list[dict], source: str = Depends(authed_source)) -> IngestResult:
    if not 1 <= len(batch) <= MAX_BATCH:
        raise HTTPException(422, f"batch size must be 1..{MAX_BATCH}")
    if not bucket.allow(source, cost=len(batch)):
        raise HTTPException(429, "rate limit exceeded")
    accepted_at = str(int(time.time() * 1000))
    rejected, pipe, n = [], r.pipeline(transaction=False), 0
    for idx, raw in enumerate(batch):
        try:
            ev = Event.model_validate(raw)
        except ValidationError as e:
            rejected.append({"index": idx, "errors": [er["msg"] for er in e.errors()]})
            continue
        if ev.source != source:
            rejected.append({"index": idx, "errors": ["source does not match api key"]})
            continue
        pipe.xadd(settings.stream, {"e": ev.model_dump_json(), "at": accepted_at})
        n += 1
    if n:
        pipe.execute()
    return IngestResult(accepted=n, rejected=rejected)


@app.get("/v1/health")
def health() -> dict:
    return {"stream_len": r.xlen(settings.stream)}
