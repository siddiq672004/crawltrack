import httpx
import pytest

from crawltrack.crawler.http_client import HTTPFetcher
from crawltrack.crawler.rate_limiter import DomainRateLimiter
from crawltrack.crawler.robots import RobotsChecker, RobotsFetchError
from crawltrack.crawler.safe_transport import SafeHTTPTransport, UnsafeAddressError


@pytest.mark.asyncio
async def test_robots_allows_and_blocks_urls() -> None:
    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            request=request,
            text="""
                User-agent: *
                Disallow: /private
                Allow: /private/public
            """,
        )

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(transport=transport) as fetcher:
        checker = RobotsChecker(fetcher)

        assert await checker.is_allowed("https://example.com/public") is True
        assert await checker.is_allowed("https://example.com/private") is False
        assert await checker.is_allowed("https://example.com/private/public") is True


@pytest.mark.asyncio
async def test_robots_policy_is_cached() -> None:
    request_count = 0

    def mock_handler(request: httpx.Request) -> httpx.Response:
        nonlocal request_count
        request_count += 1

        return httpx.Response(
            200,
            request=request,
            text="User-agent: *\nDisallow: /blocked",
        )

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(transport=transport) as fetcher:
        checker = RobotsChecker(fetcher)

        await checker.is_allowed("https://example.com/first")
        await checker.is_allowed("https://example.com/second")

    assert request_count == 1


@pytest.mark.asyncio
async def test_missing_robots_file_allows_crawling() -> None:
    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, request=request)

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(transport=transport) as fetcher:
        checker = RobotsChecker(fetcher)

        assert await checker.is_allowed("https://example.com/page") is True


@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [429, 500, 503])
async def test_temporary_robots_failure_raises(
    status_code: int,
) -> None:
    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code, request=request)

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(transport=transport) as fetcher:
        checker = RobotsChecker(fetcher)

        with pytest.raises(RobotsFetchError):
            await checker.is_allowed("https://example.com/page")


@pytest.mark.asyncio
async def test_robots_network_error_raises() -> None:
    def mock_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("Connection failed", request=request)

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(transport=transport) as fetcher:
        checker = RobotsChecker(fetcher)

        with pytest.raises(RobotsFetchError):
            await checker.is_allowed("https://example.com/page")


@pytest.mark.asyncio
async def test_robots_policies_are_separate_by_origin() -> None:
    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "first.example.com":
            return httpx.Response(
                200,
                request=request,
                text="User-agent: *\nDisallow: /",
            )

        return httpx.Response(
            200,
            request=request,
            text="User-agent: *\nAllow: /",
        )

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(transport=transport) as fetcher:
        checker = RobotsChecker(fetcher)

        assert await checker.is_allowed("https://first.example.com/page") is False
        assert await checker.is_allowed("https://second.example.com/page") is True


@pytest.mark.asyncio
async def test_robots_redirect_uses_original_origin_policy() -> None:
    requested_urls: list[str] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))

        if request.url.host == "example.com":
            return httpx.Response(
                302,
                request=request,
                headers={"Location": "https://cdn.example.net/robots.txt"},
            )

        return httpx.Response(
            200,
            request=request,
            text="User-agent: *\nDisallow: /",
        )

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        checker = RobotsChecker(fetcher)

        allowed = await checker.is_allowed("https://example.com/private")

    assert allowed is False
    assert requested_urls == [
        "https://example.com/robots.txt",
        "https://cdn.example.net/robots.txt",
    ]


@pytest.mark.asyncio
async def test_robots_redirect_without_location_raises() -> None:
    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(302, request=request)

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        checker = RobotsChecker(fetcher)

        with pytest.raises(RobotsFetchError, match="missing its Location"):
            await checker.is_allowed("https://example.com/page")


@pytest.mark.asyncio
async def test_robots_redirect_limit_is_enforced() -> None:
    request_count = 0

    def mock_handler(request: httpx.Request) -> httpx.Response:
        nonlocal request_count
        request_count += 1

        return httpx.Response(
            302,
            request=request,
            headers={"Location": "/robots.txt"},
        )

    transport = httpx.MockTransport(mock_handler)

    async with HTTPFetcher(
        transport=transport,
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        checker = RobotsChecker(fetcher)

        with pytest.raises(
            RobotsFetchError,
            match="Maximum robots.txt redirect count exceeded",
        ):
            await checker.is_allowed("https://example.com/page")

    assert request_count == 6


@pytest.mark.asyncio
async def test_robots_redirect_to_private_ip_is_blocked() -> None:
    blocked_hosts: list[str] = []

    async def reject_private_address(host: str, port: int) -> list[str]:
        blocked_hosts.append(host)
        raise UnsafeAddressError(f"Hostname resolves to non-public IP: {host}")

    class RedirectThenSafeTransport(httpx.AsyncBaseTransport):
        def __init__(self) -> None:
            self.safe_transport = SafeHTTPTransport(
                resolver=reject_private_address,
            )

        async def handle_async_request(
            self,
            request: httpx.Request,
        ) -> httpx.Response:
            if request.url.host == "example.com":
                return httpx.Response(
                    302,
                    request=request,
                    headers={
                        "Location": "http://127.0.0.1/robots.txt",
                    },
                )

            return await self.safe_transport.handle_async_request(request)

        async def aclose(self) -> None:
            await self.safe_transport.aclose()

    transport = RedirectThenSafeTransport()

    async with HTTPFetcher(transport=transport) as fetcher:
        checker = RobotsChecker(fetcher)

        with pytest.raises(UnsafeAddressError, match="non-public IP"):
            await checker.is_allowed("https://example.com/page")

    assert blocked_hosts == ["127.0.0.1"]
