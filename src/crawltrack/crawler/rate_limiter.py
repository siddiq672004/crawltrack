import asyncio
import time
from urllib.parse import urlsplit, urlunsplit


class DomainRateLimiter:
    """Enforce a minimum interval between requests to the same origin."""

    def __init__(self, min_interval: float = 1.0) -> None:
        if min_interval < 0:
            raise ValueError("min_interval cannot be negative")

        self._min_interval = min_interval
        self._next_allowed: dict[str, float] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    @staticmethod
    def _get_origin(url: str) -> str:
        parsed = urlsplit(url)

        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError("Rate limiting requires an absolute HTTP or HTTPS URL")

        return urlunsplit((parsed.scheme.lower(), parsed.netloc.lower(), "", "", ""))

    async def wait(self, url: str) -> None:
        """Wait until another request to this origin is permitted."""

        origin = self._get_origin(url)
        lock = self._locks.setdefault(origin, asyncio.Lock())

        async with lock:
            now = time.monotonic()
            next_allowed = self._next_allowed.get(origin, now)
            delay = max(0.0, next_allowed - now)

            if delay > 0:
                await asyncio.sleep(delay)

            self._next_allowed[origin] = time.monotonic() + self._min_interval
