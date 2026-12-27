import asyncio
import math
import time
from urllib.parse import urlsplit


class DomainRateLimiter:
    """Enforce a minimum interval between requests to the same origin."""

    def __init__(self, min_interval: float = 1.0) -> None:
        if not math.isfinite(min_interval) or min_interval < 0:
            raise ValueError("min_interval must be finite and non-negative")

        self._min_interval = min_interval
        self._next_allowed: dict[str, float] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    @staticmethod
    def _get_origin(url: str) -> str:
        parsed = urlsplit(url)

        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError("Rate limiting requires an absolute HTTP or HTTPS URL")

        scheme = parsed.scheme.lower()
        hostname = parsed.hostname.lower()
        port = parsed.port

        if ":" in hostname:
            hostname = f"[{hostname}]"

        default_port = 443 if scheme == "https" else 80

        if port is not None and port != default_port:
            return f"{scheme}://{hostname}:{port}"

        return f"{scheme}://{hostname}"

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
