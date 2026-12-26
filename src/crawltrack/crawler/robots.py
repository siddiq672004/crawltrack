import asyncio
import time
from urllib.parse import urljoin, urlsplit, urlunsplit

import httpx
from protego import Protego

from crawltrack.core.url_utils import normalize_url
from crawltrack.crawler.http_client import HTTPFetcher
from crawltrack.crawler.safe_transport import UnsafeAddressError

ROBOTS_CACHE_TTL_SECONDS = 24 * 60 * 60
CRAWLTRACK_USER_AGENT = "CrawlTrack"
ROBOTS_MAX_REDIRECTS = 5
ROBOTS_REDIRECT_STATUSES = {301, 302, 303, 307, 308}


class RobotsFetchError(RuntimeError):
    """Raised when robots.txt cannot temporarily be retrieved."""


class RobotsChecker:
    """Check and cache robots.txt policies for website origins."""

    def __init__(
        self,
        fetcher: HTTPFetcher,
        cache_ttl: int = ROBOTS_CACHE_TTL_SECONDS,
    ) -> None:
        self._fetcher = fetcher
        self._cache_ttl = cache_ttl
        # self._cache: dict[str, tuple[RobotFileParser | None, float]] = {}
        self._cache: dict[str, tuple[Protego | None, float]] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    @staticmethod
    def _get_origin(url: str) -> str:
        parsed = urlsplit(url)

        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError("Robots checks require an absolute HTTP or HTTPS URL")

        return urlunsplit((parsed.scheme, parsed.netloc, "", "", ""))

    async def _fetch_robots_response(
        self,
        robots_url: str,
    ) -> httpx.Response:
        """Fetch robots.txt while following a limited number of redirects."""

        current_url = robots_url

        for redirect_count in range(ROBOTS_MAX_REDIRECTS + 1):
            try:
                response = await self._fetcher.fetch_robots_txt(current_url)
            except UnsafeAddressError:
                raise
            except httpx.RequestError as error:
                raise RobotsFetchError(
                    f"Could not retrieve robots.txt from {current_url}"
                ) from error

            if response.status_code not in ROBOTS_REDIRECT_STATUSES:
                return response

            if redirect_count == ROBOTS_MAX_REDIRECTS:
                raise RobotsFetchError("Maximum robots.txt redirect count exceeded")

            location = response.headers.get("location")

            if not location:
                raise RobotsFetchError("Robots.txt redirect is missing its Location header")

            try:
                current_url = normalize_url(urljoin(current_url, location))
            except ValueError as error:
                raise RobotsFetchError(
                    "Robots.txt redirect contains an invalid destination"
                ) from error

        raise RobotsFetchError("Unexpected robots.txt redirect state")

    async def is_allowed(self, url: str) -> bool:
        """Return whether CrawlTrack may fetch the supplied URL."""

        origin = self._get_origin(url)
        cached = self._cache.get(origin)

        if cached is not None and cached[1] > time.monotonic():
            parser = cached[0]
            # return parser is None or parser.can_fetch(CRAWLTRACK_USER_AGENT, url)
            return parser is None or parser.can_fetch(
                url,
                user_agent=CRAWLTRACK_USER_AGENT,
            )
        lock = self._locks.setdefault(origin, asyncio.Lock())

        async with lock:
            # Another coroutine may have populated the cache while we waited.
            cached = self._cache.get(origin)

            if cached is not None and cached[1] > time.monotonic():
                parser = cached[0]
                # return parser is None or parser.can_fetch(CRAWLTRACK_USER_AGENT, url)
                return parser is None or parser.can_fetch(
                    url,
                    user_agent=CRAWLTRACK_USER_AGENT,
                )
            robots_url = f"{origin}/robots.txt"

            # try:
            #     response = await self._fetcher.fetch_robots_txt(robots_url)
            # except httpx.RequestError as error:
            #     raise RobotsFetchError(f"Could not retrieve robots.txt from {origin}") from error
            response = await self._fetch_robots_response(robots_url)
            if response.status_code == 429 or response.status_code >= 500:
                raise RobotsFetchError(f"Temporary robots.txt failure: HTTP {response.status_code}")

            if 400 <= response.status_code < 500:
                parser = None
            elif 200 <= response.status_code < 300:
                parser = Protego.parse(response.text)
            else:
                raise RobotsFetchError(f"Unexpected robots.txt status: HTTP {response.status_code}")

            self._cache[origin] = (
                parser,
                time.monotonic() + self._cache_ttl,
            )

            # return parser is None or parser.can_fetch(CRAWLTRACK_USER_AGENT, url)
            return parser is None or parser.can_fetch(
                url,
                user_agent=CRAWLTRACK_USER_AGENT,
            )
