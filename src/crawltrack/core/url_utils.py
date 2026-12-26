from urllib.parse import urlsplit, urlunsplit


def normalize_url(url: str) -> str:
    """Normalize an absolute HTTP or HTTPS URL."""

    parsed = urlsplit(url.strip())

    scheme = parsed.scheme.lower()
    hostname = parsed.hostname

    if scheme not in ("http", "https"):
        raise ValueError("Only HTTP and HTTPS URLs are supported")

    if not hostname:
        raise ValueError("URL must contain a hostname")

    if parsed.username is not None or parsed.password is not None:
        raise ValueError("URLs containing credentials are not supported")

    hostname = hostname.lower()
    port = parsed.port

    if ":" in hostname:
        hostname = f"[{hostname}]"

    if port is not None and (scheme, port) not in (
        ("http", 80),
        ("https", 443),
    ):
        hostname = f"{hostname}:{port}"

    return urlunsplit(
        (
            scheme,
            hostname,
            parsed.path or "/",
            parsed.query,
            "",
        )
    )


def is_same_origin(url: str, reference_url: str) -> bool:
    """Return whether two URLs share the same scheme, hostname, and port."""

    normalized_url = normalize_url(url)
    normalized_reference = normalize_url(reference_url)

    url_parts = urlsplit(normalized_url)
    reference_parts = urlsplit(normalized_reference)

    return (
        url_parts.scheme == reference_parts.scheme
        and url_parts.hostname == reference_parts.hostname
        and url_parts.port == reference_parts.port
    )
