import httpx
import pytest

from crawltrack.crawler.http_client import HTTPFetcher
from crawltrack.crawler.rate_limiter import DomainRateLimiter
from crawltrack.crawler.robots import RobotsChecker
from crawltrack.crawler.service import (
    OutOfScopeRedirect,
    RobotsDisallowedRedirect,
    fetch_with_robots_redirects,
)


@pytest.mark.asyncio
async def test_redirect_to_allowed_destination() -> None:
    """Follow a redirect when the destination allows crawling."""

    requested_urls: list[str] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))

        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                text="User-agent: *\nAllow: /\n",
                request=request,
            )

        if request.url.path == "/old":
            return httpx.Response(
                301,
                headers={"Location": "/new"},
                request=request,
            )

        return httpx.Response(
            200,
            content=b"Final page",
            request=request,
        )

    transport = httpx.MockTransport(mock_handler)

    # async with HTTPFetcher(transport=transport) as fetcher:
    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        checker = RobotsChecker(fetcher)

        result = await fetch_with_robots_redirects(
            fetcher,
            checker,
            "https://example.com/old",
            seed_url="https://example.com/",
        )

    assert result.status_code == 200
    assert result.final_url == "https://example.com/new"
    assert result.content == b"Final page"
    assert requested_urls == [
        "https://example.com/old",
        "https://example.com/robots.txt",
        "https://example.com/new",
    ]


@pytest.mark.asyncio
async def test_redirect_to_disallowed_destination() -> None:
    """Do not fetch a redirect destination disallowed by robots.txt."""

    requested_urls: list[str] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))

        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                text="User-agent: *\nDisallow: /private\n",
                request=request,
            )

        if request.url.path == "/public":
            return httpx.Response(
                302,
                headers={"Location": "/private"},
                request=request,
            )

        return httpx.Response(200, request=request)

    transport = httpx.MockTransport(mock_handler)

    # async with HTTPFetcher(transport=transport) as fetcher:
    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        checker = RobotsChecker(fetcher)

        with pytest.raises(RobotsDisallowedRedirect):
            await fetch_with_robots_redirects(
                fetcher,
                checker,
                "https://example.com/public",
                seed_url="https://example.com/",
            )

    assert requested_urls == [
        "https://example.com/public",
        "https://example.com/robots.txt",
    ]


@pytest.mark.asyncio
async def test_redirect_loop_stops_at_maximum() -> None:
    """Stop following redirects after the configured maximum."""

    requested_urls: list[str] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))

        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                text="User-agent: *\nAllow: /\n",
                request=request,
            )

        return httpx.Response(
            301,
            headers={"Location": "/loop"},
            request=request,
        )

    transport = httpx.MockTransport(mock_handler)

    # async with HTTPFetcher(transport=transport) as fetcher:
    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        checker = RobotsChecker(fetcher)

        with pytest.raises(httpx.TooManyRedirects):
            await fetch_with_robots_redirects(
                fetcher,
                checker,
                "https://example.com/loop",
                seed_url="https://example.com/",
            )

    redirect_requests = [url for url in requested_urls if url.endswith("/loop")]

    assert len(redirect_requests) == 11
    assert requested_urls.count("https://example.com/robots.txt") == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "destination",
    [
        "https://external.example.org/page",
        "https://www.example.com/page",
        "http://example.com/page",
        "https://example.com:8443/page",
    ],
)
async def test_redirect_outside_scope(destination: str) -> None:
    """Reject external redirects before requesting the destination."""

    requested_urls: list[str] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))

        return httpx.Response(
            302,
            headers={"Location": destination},
            request=request,
        )

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        checker = RobotsChecker(fetcher)

        with pytest.raises(OutOfScopeRedirect):
            await fetch_with_robots_redirects(
                fetcher,
                checker,
                "https://example.com/old",
                seed_url="https://example.com/",
            )

    assert requested_urls == ["https://example.com/old"]
