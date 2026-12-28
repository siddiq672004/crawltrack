import socket

import httpcore
import pytest

from crawltrack.crawler.safe_transport import (
    SafeHTTPTransport,
    SafeNetworkBackend,
    is_public_ip,
    resolve_public_addresses,
)


@pytest.mark.asyncio
async def test_resolve_public_addresses_returns_public_ips(monkeypatch):
    async def fake_getaddrinfo(host, port, **kwargs):
        return [
            (
                socket.AF_INET,
                socket.SOCK_STREAM,
                socket.IPPROTO_TCP,
                "",
                ("8.8.8.8", port),
            ),
            (
                socket.AF_INET6,
                socket.SOCK_STREAM,
                socket.IPPROTO_TCP,
                "",
                ("2606:4700:4700::1111", port, 0, 0),
            ),
        ]

    monkeypatch.setattr(
        "crawltrack.crawler.safe_transport.anyio.getaddrinfo",
        fake_getaddrinfo,
    )

    result = await resolve_public_addresses("example.com", 443)

    assert result == ["8.8.8.8", "2606:4700:4700::1111"]


@pytest.mark.asyncio
async def test_resolve_public_addresses_rejects_private_ip(monkeypatch):
    async def fake_getaddrinfo(host, port, **kwargs):
        return [
            (
                socket.AF_INET,
                socket.SOCK_STREAM,
                socket.IPPROTO_TCP,
                "",
                ("8.8.8.8", port),
            ),
            (
                socket.AF_INET,
                socket.SOCK_STREAM,
                socket.IPPROTO_TCP,
                "",
                ("192.168.1.10", port),
            ),
        ]

    monkeypatch.setattr(
        "crawltrack.crawler.safe_transport.anyio.getaddrinfo",
        fake_getaddrinfo,
    )

    with pytest.raises(ValueError, match="non-public IP"):
        await resolve_public_addresses("example.com", 443)


@pytest.mark.asyncio
async def test_resolve_public_addresses_rejects_empty_results(monkeypatch):
    async def fake_getaddrinfo(host, port, **kwargs):
        return []

    monkeypatch.setattr(
        "crawltrack.crawler.safe_transport.anyio.getaddrinfo",
        fake_getaddrinfo,
    )

    with pytest.raises(OSError, match="No IP addresses"):
        await resolve_public_addresses("example.com", 443)


@pytest.mark.asyncio
async def test_resolve_public_addresses_handles_dns_failure(monkeypatch):
    async def fake_getaddrinfo(host, port, **kwargs):
        raise OSError("DNS unavailable")

    monkeypatch.setattr(
        "crawltrack.crawler.safe_transport.anyio.getaddrinfo",
        fake_getaddrinfo,
    )

    with pytest.raises(OSError, match="DNS resolution failed"):
        await resolve_public_addresses("example.com", 443)


class FakeStream(httpcore.AsyncNetworkStream):
    def __init__(self, response: bytes = b"") -> None:
        self.response = response
        self.tls_server_hostname: str | None = None
        self.tls_check_hostname: bool | None = None
        self.tls_verify_mode: int | None = None

    async def read(self, max_bytes, timeout=None):
        response = self.response
        self.response = b""
        return response

    async def write(self, buffer, timeout=None):
        return None

    async def aclose(self):
        return None

    async def start_tls(self, ssl_context, server_hostname=None, timeout=None):
        self.tls_server_hostname = server_hostname
        self.tls_check_hostname = ssl_context.check_hostname
        self.tls_verify_mode = ssl_context.verify_mode
        return self

    def get_extra_info(self, info):
        return None


class FakeBackend(httpcore.AsyncNetworkBackend):
    def __init__(self, stream: FakeStream | None = None) -> None:
        self.connected_hosts: list[str] = []
        self.stream = stream or FakeStream()

    async def connect_tcp(
        self,
        host,
        port,
        timeout=None,
        local_address=None,
        socket_options=None,
    ):
        self.connected_hosts.append(host)
        return self.stream

    async def connect_unix_socket(
        self,
        path,
        timeout=None,
        socket_options=None,
    ):
        raise NotImplementedError

    async def sleep(self, seconds):
        return None


@pytest.mark.asyncio
async def test_backend_connects_to_validated_ip_not_hostname():
    fake_backend = FakeBackend()

    async def fake_resolver(host, port):
        assert host == "example.com"
        assert port == 443
        return ["8.8.8.8"]

    backend = SafeNetworkBackend(
        network_backend=fake_backend,
        resolver=fake_resolver,
    )

    await backend.connect_tcp("example.com", 443)

    assert fake_backend.connected_hosts == ["8.8.8.8"]


@pytest.mark.asyncio
async def test_backend_never_connects_when_resolver_rejects_private_ip():
    fake_backend = FakeBackend()

    async def unsafe_resolver(host, port):
        raise ValueError("Non-public IP address")

    backend = SafeNetworkBackend(
        network_backend=fake_backend,
        resolver=unsafe_resolver,
    )

    with pytest.raises(ValueError, match="Non-public IP"):
        await backend.connect_tcp("example.com", 443)

    assert fake_backend.connected_hosts == []


import httpx


@pytest.mark.asyncio
async def test_safe_transport_rejects_private_ip_before_connection():
    fake_backend = FakeBackend()

    async def unsafe_resolver(host, port):
        raise ValueError("Hostname resolves to non-public IP")

    transport = SafeHTTPTransport(
        network_backend=fake_backend,
        resolver=unsafe_resolver,
    )

    async with httpx.AsyncClient(transport=transport) as client:
        with pytest.raises(ValueError, match="non-public IP"):
            await client.get("https://example.com/")

    assert fake_backend.connected_hosts == []


@pytest.mark.asyncio
async def test_safe_transport_uses_validated_ip():
    fake_backend = FakeBackend()

    async def fake_resolver(host, port):
        assert host == "example.com"
        return ["8.8.8.8"]

    transport = SafeHTTPTransport(
        network_backend=fake_backend,
        resolver=fake_resolver,
    )

    async with httpx.AsyncClient(transport=transport) as client:
        with pytest.raises(httpx.RemoteProtocolError):
            await client.get("http://example.com/")

    assert fake_backend.connected_hosts == ["8.8.8.8"]


@pytest.mark.asyncio
async def test_backend_converts_dns_failure_to_connect_error():
    fake_backend = FakeBackend()

    async def failing_resolver(host, port):
        raise OSError("DNS unavailable")

    backend = SafeNetworkBackend(
        network_backend=fake_backend,
        resolver=failing_resolver,
    )

    with pytest.raises(httpcore.ConnectError, match="DNS resolution failed"):
        await backend.connect_tcp("example.com", 443)

    assert fake_backend.connected_hosts == []


@pytest.mark.asyncio
async def test_safe_transport_returns_successful_http_response():
    response_bytes = b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nhello"

    fake_backend = FakeBackend(stream=FakeStream(response=response_bytes))

    async def fake_resolver(host, port):
        return ["8.8.8.8"]

    transport = SafeHTTPTransport(
        network_backend=fake_backend,
        resolver=fake_resolver,
    )

    async with httpx.AsyncClient(transport=transport) as client:
        response = await client.get("http://example.com/")

    assert response.status_code == 200
    assert response.text == "hello"
    assert fake_backend.connected_hosts == ["8.8.8.8"]


@pytest.mark.asyncio
async def test_safe_transport_preserves_tls_hostname_and_verification():
    response_bytes = b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\nhello"

    fake_stream = FakeStream(response=response_bytes)
    fake_backend = FakeBackend(stream=fake_stream)

    async def fake_resolver(host, port):
        assert host == "example.com"
        assert port == 443
        return ["8.8.8.8"]

    transport = SafeHTTPTransport(
        network_backend=fake_backend,
        resolver=fake_resolver,
    )

    async with httpx.AsyncClient(transport=transport) as client:
        response = await client.get("https://example.com/")

    assert response.status_code == 200
    assert response.text == "hello"
    assert fake_backend.connected_hosts == ["8.8.8.8"]
    assert fake_stream.tls_server_hostname == "example.com"
    assert fake_stream.tls_check_hostname is True
    assert fake_stream.tls_verify_mode == 2  # ssl.CERT_REQUIRED


@pytest.mark.parametrize(
    "address",
    [
        "8.8.8.8",
        "1.1.1.1",
        "2606:4700:4700::1111",
    ],
)
def test_is_public_ip_accepts_global_addresses(address):
    assert is_public_ip(address) is True


@pytest.mark.parametrize(
    "address",
    [
        "127.0.0.1",
        "10.0.0.1",
        "172.16.0.1",
        "192.168.1.1",
        "169.254.169.254",
        "::1",
        "fc00::1",
        "fe80::1",
        "::ffff:127.0.0.1",
        "not-an-ip",
    ],
)
def test_is_public_ip_rejects_non_global_addresses(address):
    assert is_public_ip(address) is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "address",
    [
        "127.0.0.1",
        "10.0.0.1",
        "172.16.0.1",
        "192.168.1.1",
        "169.254.169.254",
        "0.0.0.0",
        "::1",
        "fc00::1",
        "fe80::1",
        "::ffff:127.0.0.1",
    ],
)
async def test_resolver_rejects_non_public_addresses(monkeypatch, address):
    async def fake_getaddrinfo(host, port, **kwargs):
        family = socket.AF_INET6 if ":" in address else socket.AF_INET
        return [
            (
                family,
                socket.SOCK_STREAM,
                socket.IPPROTO_TCP,
                "",
                (address, port),
            )
        ]

    monkeypatch.setattr(
        "crawltrack.crawler.safe_transport.anyio.getaddrinfo",
        fake_getaddrinfo,
    )

    with pytest.raises(ValueError, match="non-public IP"):
        await resolve_public_addresses("example.com", 443)


@pytest.mark.asyncio
async def test_resolver_rejects_mixed_public_and_private_addresses(
    monkeypatch,
):
    async def fake_getaddrinfo(host, port, **kwargs):
        return [
            (
                socket.AF_INET,
                socket.SOCK_STREAM,
                socket.IPPROTO_TCP,
                "",
                ("8.8.8.8", port),
            ),
            (
                socket.AF_INET,
                socket.SOCK_STREAM,
                socket.IPPROTO_TCP,
                "",
                ("127.0.0.1", port),
            ),
        ]

    monkeypatch.setattr(
        "crawltrack.crawler.safe_transport.anyio.getaddrinfo",
        fake_getaddrinfo,
    )

    with pytest.raises(ValueError, match="non-public IP"):
        await resolve_public_addresses("example.com", 443)


@pytest.mark.parametrize(
    "address",
    [
        "224.0.0.1",
        "239.255.255.250",
        "ff02::1",
        "ff05::1",
    ],
)
def test_is_public_ip_rejects_multicast_addresses(address):
    assert is_public_ip(address) is False
