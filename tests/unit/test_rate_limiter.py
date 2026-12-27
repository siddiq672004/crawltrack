import asyncio
import time

import pytest

from crawltrack.crawler.rate_limiter import DomainRateLimiter


@pytest.mark.asyncio
async def test_first_request_does_not_wait() -> None:
    limiter = DomainRateLimiter(min_interval=0.1)

    start = time.monotonic()
    await limiter.wait("https://example.com/")
    elapsed = time.monotonic() - start

    assert elapsed < 0.05


@pytest.mark.asyncio
async def test_same_origin_requests_are_rate_limited() -> None:
    limiter = DomainRateLimiter(min_interval=0.1)

    start = time.monotonic()

    await limiter.wait("https://example.com/first")
    await limiter.wait("https://example.com/second")

    elapsed = time.monotonic() - start

    assert elapsed >= 0.09


@pytest.mark.asyncio
async def test_different_origins_are_independent() -> None:
    limiter = DomainRateLimiter(min_interval=0.2)

    start = time.monotonic()

    await asyncio.gather(
        limiter.wait("https://first.example.com/"),
        limiter.wait("https://second.example.com/"),
    )

    elapsed = time.monotonic() - start

    assert elapsed < 0.1


@pytest.mark.asyncio
async def test_concurrent_requests_to_same_origin_are_limited() -> None:
    limiter = DomainRateLimiter(min_interval=0.1)

    start = time.monotonic()

    await asyncio.gather(
        limiter.wait("https://example.com/first"),
        limiter.wait("https://example.com/second"),
        limiter.wait("https://example.com/third"),
    )

    elapsed = time.monotonic() - start

    assert elapsed >= 0.19


@pytest.mark.asyncio
async def test_invalid_url_is_rejected() -> None:
    limiter = DomainRateLimiter()

    with pytest.raises(ValueError):
        await limiter.wait("ftp://example.com/file")


def test_negative_interval_is_rejected() -> None:
    with pytest.raises(ValueError):
        DomainRateLimiter(min_interval=-1)


@pytest.mark.asyncio
async def test_default_port_and_implicit_port_share_rate_limit() -> None:
    limiter = DomainRateLimiter(min_interval=0.1)

    start = time.monotonic()

    await limiter.wait("https://example.com/first")
    await limiter.wait("https://example.com:443/second")

    elapsed = time.monotonic() - start

    assert elapsed >= 0.09


@pytest.mark.asyncio
async def test_invalid_port_is_rejected() -> None:
    limiter = DomainRateLimiter()

    with pytest.raises(ValueError):
        await limiter.wait("https://example.com:abc/")


@pytest.mark.parametrize(
    "interval",
    [-1, float("inf"), float("-inf"), float("nan")],
)
def test_invalid_intervals_are_rejected(interval: float) -> None:
    with pytest.raises(ValueError):
        DomainRateLimiter(min_interval=interval)
