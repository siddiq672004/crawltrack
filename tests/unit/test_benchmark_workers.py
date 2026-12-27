import httpx
import pytest

from benchmarks.benchmark_workers import (
    SYNTHETIC_HTML,
    create_mock_handler,
    prepare_benchmark_job,
    start_local_http_server,
)
from crawltrack.crawler.http_client import HTTPFetcher
from crawltrack.crawler.rate_limiter import DomainRateLimiter
from crawltrack.crawler.safe_transport import SafeHTTPTransport


def test_mock_handler_serves_robots_txt() -> None:
    handler = create_mock_handler()
    request = httpx.Request("GET", "https://example.com/robots.txt")

    response = handler(request)

    assert response.status_code == 200
    assert response.text == "User-agent: *\nAllow: /"


def test_mock_handler_serves_synthetic_html() -> None:
    handler = create_mock_handler()
    request = httpx.Request("GET", "https://example.com/page-1")

    response = handler(request)

    assert response.status_code == 200
    assert response.headers["content-type"] == "text/html; charset=utf-8"
    assert response.text == SYNTHETIC_HTML


@pytest.mark.asyncio
async def test_prepare_benchmark_job_rejects_zero_urls() -> None:
    with pytest.raises(ValueError, match="URL count must be positive"):
        await prepare_benchmark_job(0, "example.com")


@pytest.mark.asyncio
async def test_prepare_benchmark_job_rejects_negative_urls() -> None:
    with pytest.raises(ValueError, match="URL count must be positive"):
        await prepare_benchmark_job(-1, "example.com")


@pytest.mark.asyncio
async def test_local_server_serves_robots_and_html() -> None:
    server, port = await start_local_http_server()

    async def local_resolver(host: str, resolved_port: int) -> list[str]:
        assert host == "localhost"
        assert resolved_port == port
        return ["127.0.0.1"]

    try:
        transport = SafeHTTPTransport(resolver=local_resolver)

        async with HTTPFetcher(
            transport=transport,
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            robots = await fetcher.fetch(f"http://localhost:{port}/robots.txt")
            page = await fetcher.fetch(f"http://localhost:{port}/page-1")

        assert robots.status_code == 200
        assert robots.content == b"User-agent: *\nAllow: /"
        assert page.status_code == 200
        assert SYNTHETIC_HTML.encode("utf-8") == page.content
    finally:
        server.close()
        await server.wait_closed()
