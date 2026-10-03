from eventsvc.ratelimit import TokenBucket


def test_burst_then_refill(r):
    b = TokenBucket(r, capacity=10, refill_per_s=5)
    t = 1_000_000
    assert b.allow("s", cost=10, now_ms=t)
    assert not b.allow("s", cost=1, now_ms=t)
    assert not b.allow("s", cost=3, now_ms=t + 500)     # only 2.5 tokens back after 0.5s
    assert b.allow("s", cost=2, now_ms=t + 500)
    assert b.allow("s", cost=10, now_ms=t + 60_000)     # refills to capacity, never above
    assert not b.allow("s", cost=1, now_ms=t + 60_000)


def test_buckets_are_per_source(r):
    b = TokenBucket(r, capacity=1, refill_per_s=0.001)
    assert b.allow("a", now_ms=1) and b.allow("b", now_ms=1)
    assert not b.allow("a", now_ms=2)
