from dataclasses import dataclass
from typing import Self

import httpx

from crawltrack.crawler.rate_limiter import DomainRateLimiter
from crawltrack.crawler.safe_transport import SafeHTTPTransport


class ResponseTooLargeError(ValueError):
    """Raised when an HTTP response exceeds the configured size limit."""


@dataclass(frozen=True, slots=True)
class FetchResult:
    """Represents the result of an HTTP request."""

    url: str
    final_url: str
    status_code: int
    headers: httpx.Headers
    content: bytes


class HTTPFetcher:
    """Asynchronous HTTP client for fetching webpages."""

    def __init__(
        self,
        timeout: float = 15.0,
        max_connections: int = 20,
        transport: httpx.AsyncBaseTransport | None = None,
        rate_limiter: DomainRateLimiter | None = None,
        max_response_bytes: int = 5 * 1024 * 1024,
    ) -> None:
        if max_response_bytes <= 0:
            raise ValueError("max_response_bytes must be positive")

        self._max_response_bytes = max_response_bytes
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout),
            follow_redirects=False,
            limits=httpx.Limits(
                max_connections=max_connections,
                max_keepalive_connections=10,
            ),
            headers={"User-Agent": "CrawlTrack/0.1 (+https://example.com/bot)"},
            transport=(
                transport
                if transport is not None
                else SafeHTTPTransport(
                    limits=httpx.Limits(
                        max_connections=max_connections,
                        max_keepalive_connections=10,
                    ),
                )
            ),
            trust_env=False,
        )

        self._rate_limiter = rate_limiter or DomainRateLimiter()

    async def _request_limited(
        self,
        url: str,
        *,
        follow_redirects: bool = False,
    ) -> httpx.Response:
        """Stream an HTTP response while enforcing a decoded-size limit."""

        async with self._client.stream(
            "GET",
            url,
            follow_redirects=follow_redirects,
        ) as response:
            content = bytearray()

            async for chunk in response.aiter_bytes(chunk_size=64 * 1024):
                content.extend(chunk)

                if len(content) > self._max_response_bytes:
                    raise ResponseTooLargeError(
                        f"Response from {url} exceeded {self._max_response_bytes} bytes"
                    )

            headers = httpx.Headers(response.headers)
            headers.pop("content-encoding", None)
            headers.pop("transfer-encoding", None)
            headers["content-length"] = str(len(content))

            return httpx.Response(
                status_code=response.status_code,
                headers=headers,
                content=bytes(content),
                request=response.request,
                # url=response.url,
                extensions=response.extensions,
            )

    async def fetch_once(self, url: str) -> httpx.Response:
        """Fetch one URL without automatically following redirects."""
        await self._rate_limiter.wait(url)
        return await self._request_limited(url)

    async def fetch(self, url: str) -> FetchResult:
        """Fetch a URL and return its response."""
        await self._rate_limiter.wait(url)
        response = await self._request_limited(url)
        response.raise_for_status()

        return FetchResult(
            url=url,
            final_url=str(response.url),
            status_code=response.status_code,
            headers=response.headers,
            content=response.content,
        )

    async def fetch_robots_txt(self, url: str) -> httpx.Response:
        """Fetch robots.txt without raising for HTTP error status codes."""
        await self._rate_limiter.wait(url)
        return await self._request_limited(url)

    async def close(self) -> None:
        """Close the HTTP client."""
        await self._client.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.close()
