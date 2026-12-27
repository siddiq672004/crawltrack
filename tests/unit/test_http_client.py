import asyncio
import socket

import httpx
import pytest

from crawltrack.crawler.http_client import HTTPFetcher, ResponseTooLargeError
from crawltrack.crawler.rate_limiter import DomainRateLimiter
from crawltrack.crawler.safe_transport import SafeHTTPTransport


@pytest.mark.asyncio
async def test_fetch_success() -> None:
    """Test that the fetcher returns a successful response."""

    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            status_code=200,
            headers={"content-type": "text/html"},
            content=b"<html><title>Hello</title></html>",
        )

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        result = await fetcher.fetch("https://example.com")

    assert result.status_code == 200
    assert result.url == "https://example.com"
    assert result.final_url == "https://example.com"
    assert result.content == b"<html><title>Hello</title></html>"
    assert result.headers["content-type"] == "text/html"


@pytest.mark.asyncio
async def test_fetch_http_error() -> None:
    """Test that HTTP error responses raise an exception."""

    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code=404)

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        with pytest.raises(httpx.HTTPStatusError):
            await fetcher.fetch("https://example.com/missing")


@pytest.mark.asyncio
async def test_fetch_network_error() -> None:
    """Test that network errors propagate to the caller."""

    def mock_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("Connection failed", request=request)

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        with pytest.raises(httpx.ConnectError):
            await fetcher.fetch("https://example.com")


@pytest.mark.asyncio
async def test_fetch_does_not_automatically_follow_redirects() -> None:
    """Test that fetch does not follow redirects automatically."""

    requested_urls: list[str] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))

        if request.url.path == "/old":
            return httpx.Response(
                status_code=301,
                headers={"Location": "/new"},
            )

        return httpx.Response(
            status_code=200,
            content=b"New page",
        )

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        with pytest.raises(httpx.HTTPStatusError):
            await fetcher.fetch("https://example.com/old")

    assert requested_urls == ["https://example.com/old"]


@pytest.mark.asyncio
async def test_fetch_timeout() -> None:
    """Test that request timeouts propagate to the caller."""

    def mock_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout(
            "Request timed out",
            request=request,
        )

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        with pytest.raises(httpx.TimeoutException):
            await fetcher.fetch("https://example.com")


@pytest.mark.asyncio
async def test_fetch_once_does_not_follow_redirects() -> None:
    """Test that fetch_once returns the redirect without following it."""

    requested_urls: list[str] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))

        if request.url.path == "/old":
            return httpx.Response(
                status_code=301,
                headers={"Location": "/new"},
            )

        return httpx.Response(
            status_code=200,
            content=b"New page",
        )

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        response = await fetcher.fetch_once("https://example.com/old")

    assert response.status_code == 301
    assert response.headers["location"] == "/new"
    assert requested_urls == ["https://example.com/old"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1",
        "http://10.0.0.1",
        "http://169.254.169.254",
        "http://[::1]",
    ],
)
async def test_default_transport_blocks_private_addresses(url: str) -> None:
    """Test that the default transport rejects non-public IP addresses."""

    async with HTTPFetcher(
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        with pytest.raises(ValueError, match="non-public IP addresses"):
            await fetcher.fetch(url)


@pytest.mark.asyncio
async def test_default_transport_blocks_hostname_resolving_to_private_ip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test that a hostname resolving to a private IP is rejected."""

    async def fake_getaddrinfo(host, port, **kwargs):
        return [
            (
                socket.AF_INET,
                socket.SOCK_STREAM,
                socket.IPPROTO_TCP,
                "",
                ("192.168.1.10", port),
            )
        ]

    monkeypatch.setattr(
        "crawltrack.crawler.safe_transport.anyio.getaddrinfo",
        fake_getaddrinfo,
    )

    async with HTTPFetcher(
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        with pytest.raises(ValueError, match="non-public IP addresses"):
            await fetcher.fetch("http://internal.example")


@pytest.mark.asyncio
async def test_fetch_accepts_response_at_size_limit() -> None:
    """Test that a response exactly at the configured limit is accepted."""

    content = b"a" * 100

    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code=200, content=content)

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
        max_response_bytes=100,
    ) as fetcher:
        result = await fetcher.fetch("https://example.com")

    assert result.content == content


@pytest.mark.asyncio
async def test_fetch_rejects_response_over_size_limit() -> None:
    """Test that a response exceeding the configured limit is rejected."""

    content = b"a" * 101

    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code=200, content=content)

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
        max_response_bytes=100,
    ) as fetcher:
        with pytest.raises(ResponseTooLargeError):
            await fetcher.fetch("https://example.com")


@pytest.mark.asyncio
async def test_fetch_once_rejects_response_over_size_limit() -> None:
    """Test that fetch_once enforces the response-size limit."""

    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code=200, content=b"a" * 101)

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
        max_response_bytes=100,
    ) as fetcher:
        with pytest.raises(ResponseTooLargeError):
            await fetcher.fetch_once("https://example.com")


@pytest.mark.asyncio
async def test_fetch_robots_txt_rejects_response_over_size_limit() -> None:
    """Test that robots.txt fetching enforces the response-size limit."""

    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code=200, content=b"a" * 101)

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
        max_response_bytes=100,
    ) as fetcher:
        with pytest.raises(ResponseTooLargeError):
            await fetcher.fetch_robots_txt("https://example.com/robots.txt")


@pytest.mark.asyncio
async def test_fetch_uses_real_local_http_connection() -> None:
    """Test HTTP fetching over a real TCP connection to a local server."""

    async def handle_client(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        await reader.readuntil(b"\r\n\r\n")

        body = b"<html><title>Local server</title></html>"
        response = (
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: text/html\r\n"
            + f"Content-Length: {len(body)}\r\n".encode()
            + b"Connection: close\r\n"
            + b"\r\n"
            + body
        )

        writer.write(response)
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(
        handle_client,
        host="127.0.0.1",
        port=0,
    )

    try:
        port = server.sockets[0].getsockname()[1]

        async def local_resolver(host: str, port: int) -> list[str]:
            assert host == "localhost"
            return ["127.0.0.1"]

        transport = SafeHTTPTransport(resolver=local_resolver)

        async with HTTPFetcher(
            transport=transport,
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            result = await fetcher.fetch(f"http://localhost:{port}/page")

        assert result.status_code == 200
        assert result.content == b"<html><title>Local server</title></html>"
        assert result.headers["content-type"] == "text/html"
    finally:
        server.close()
        await server.wait_closed()
