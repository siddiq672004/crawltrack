import ipaddress
import socket
import ssl
from collections.abc import AsyncIterable, Awaitable, Callable, Iterable

import anyio
import httpcore
import httpx
from httpcore._backends.auto import AutoBackend
from httpcore._backends.base import AsyncNetworkBackend, AsyncNetworkStream
from httpx._transports.default import (
    AsyncResponseStream,
    map_httpcore_exceptions,
)

type SocketOption = (
    tuple[int, int, int] | tuple[int, int, bytes | bytearray] | tuple[int, int, None, int]
)

type AddressResolver = Callable[[str, int], Awaitable[list[str]]]


class UnsafeAddressError(ValueError):
    """Raised when a hostname resolves to a non-public IP address."""


def is_public_ip(address: str) -> bool:
    """Return whether an IP address is globally routable."""
    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        return False

    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped

    return ip.is_global and not ip.is_multicast


async def resolve_public_addresses(host: str, port: int) -> list[str]:
    """Resolve a hostname and reject non-public IP addresses."""
    try:
        results = await anyio.getaddrinfo(
            host,
            port,
            type=socket.SOCK_STREAM,
        )
    except OSError as error:
        raise OSError(f"DNS resolution failed for {host}") from error

    addresses = list(dict.fromkeys(result[4][0] for result in results))

    if not addresses:
        raise OSError(f"No IP addresses found for {host}")

    unsafe_addresses = [address for address in addresses if not is_public_ip(address)]

    if unsafe_addresses:
        raise UnsafeAddressError(
            f"Hostname {host} resolves to non-public IP addresses: {unsafe_addresses}"
        )
    return addresses


class SafeNetworkBackend(AsyncNetworkBackend):
    """Prevent HTTP connections to non-public IP addresses."""

    def __init__(
        self,
        network_backend: AsyncNetworkBackend | None = None,
        resolver: AddressResolver = resolve_public_addresses,
    ) -> None:
        self._backend = network_backend or AutoBackend()
        self._resolver = resolver

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[SocketOption] | None = None,
    ) -> AsyncNetworkStream:
        try:
            addresses = await self._resolver(host, port)
        except OSError as error:
            raise httpcore.ConnectError(f"DNS resolution failed for {host}") from error
        last_error: Exception | None = None

        for address in addresses:
            try:
                return await self._backend.connect_tcp(
                    address,
                    port,
                    timeout=timeout,
                    local_address=local_address,
                    socket_options=socket_options,
                )
            except (httpcore.ConnectError, httpcore.ConnectTimeout) as error:
                last_error = error

        if last_error is not None:
            raise last_error

        raise httpcore.ConnectError(f"Could not connect to {host}")

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Iterable[SocketOption] | None = None,
    ) -> AsyncNetworkStream:
        raise ValueError("Unix socket connections are not permitted")

    async def sleep(self, seconds: float) -> None:
        await self._backend.sleep(seconds)


class SafeHTTPTransport(httpx.AsyncBaseTransport):
    """HTTPX transport that connects only to validated public IP addresses."""

    def __init__(
        self,
        verify: ssl.SSLContext | str | bool = True,
        limits: httpx.Limits | None = None,
        network_backend: AsyncNetworkBackend | None = None,
        resolver: AddressResolver = resolve_public_addresses,
    ) -> None:
        limits = limits or httpx.Limits()

        ssl_context = httpx.create_ssl_context(verify=verify)

        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=ssl_context,
            max_connections=limits.max_connections,
            max_keepalive_connections=limits.max_keepalive_connections,
            keepalive_expiry=limits.keepalive_expiry,
            network_backend=SafeNetworkBackend(
                network_backend=network_backend,
                resolver=resolver,
            ),
        )

    async def handle_async_request(
        self,
        request: httpx.Request,
    ) -> httpx.Response:
        core_request = httpcore.Request(
            method=request.method,
            url=httpcore.URL(
                scheme=request.url.raw_scheme,
                host=request.url.raw_host,
                port=request.url.port,
                target=request.url.raw_path,
            ),
            headers=request.headers.raw,
            content=request.stream,
            extensions=request.extensions,
        )

        with map_httpcore_exceptions():
            response = await self._pool.handle_async_request(core_request)

        if not isinstance(response.stream, AsyncIterable):
            raise TypeError("HTTP response stream is not asynchronous")

        return httpx.Response(
            status_code=response.status,
            headers=response.headers,
            stream=AsyncResponseStream(response.stream),
            extensions=response.extensions,
        )

    async def aclose(self) -> None:
        await self._pool.aclose()
