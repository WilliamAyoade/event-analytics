"""Token-bucket rate limiter, one bucket per source, evaluated atomically in Redis."""
import time

import redis

# KEYS[1] bucket hash; ARGV: capacity, refill_per_s, now_ms, cost
_LUA = """
local cap    = tonumber(ARGV[1])
local rate   = tonumber(ARGV[2])
local now    = tonumber(ARGV[3])
local cost   = tonumber(ARGV[4])
local b      = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(b[1]) or cap
local ts     = tonumber(b[2]) or now
tokens = math.min(cap, tokens + (now - ts) / 1000.0 * rate)
local ok = 0
if tokens >= cost then tokens = tokens - cost; ok = 1 end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(cap / rate * 1000) + 1000)
return {ok, tostring(tokens)}
"""


class TokenBucket:
    def __init__(self, r: redis.Redis, capacity: int, refill_per_s: float):
        self.r, self.capacity, self.rate = r, capacity, refill_per_s
        self._script = r.register_script(_LUA)

    def allow(self, source: str, cost: int = 1, now_ms: int | None = None) -> bool:
        now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
        ok, _ = self._script(keys=[f"rl:{source}"], args=[self.capacity, self.rate, now_ms, cost])
        return ok == 1
