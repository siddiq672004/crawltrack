import pytest

from crawltrack.core.url_utils import is_same_origin, normalize_url


@pytest.mark.parametrize(
    ("original", "expected"),
    [
        ("HTTPS://Example.COM", "https://example.com/"),
        ("https://example.com/#about", "https://example.com/"),
        ("https://example.com:443/", "https://example.com/"),
        ("http://example.com:80/", "http://example.com/"),
        ("http://example.com:8080/", "http://example.com:8080/"),
        ("https://example.com/About", "https://example.com/About"),
        ("https://example.com/about/", "https://example.com/about/"),
        ("https://example.com?q=python", "https://example.com/?q=python"),
        ("  https://example.com  ", "https://example.com/"),
        ("http://[::1]:80/", "http://[::1]/"),
    ],
)
def test_normalize_url(original: str, expected: str) -> None:
    assert normalize_url(original) == expected


@pytest.mark.parametrize(
    "url",
    [
        "",
        "example.com",
        "ftp://example.com",
        "https://",
        "https://user:password@example.com",
        "https://example.com:99999",
        "javascript:alert(1)",
    ],
)
def test_invalid_url(url: str) -> None:
    with pytest.raises(ValueError):
        normalize_url(url)


@pytest.mark.parametrize(
    ("url", "reference_url", "expected"),
    [
        (
            "https://example.com/about",
            "https://example.com/",
            True,
        ),
        (
            "https://example.com/contact",
            "https://example.com/about",
            True,
        ),
        (
            "http://example.com/",
            "https://example.com/",
            False,
        ),
        (
            "https://another.com/",
            "https://example.com/",
            False,
        ),
        (
            "https://example.com:8443/",
            "https://example.com/",
            False,
        ),
        (
            "https://EXAMPLE.COM/about",
            "https://example.com/",
            True,
        ),
        (
            "https://example.com:443/about",
            "https://example.com/",
            True,
        ),
    ],
)
def test_is_same_origin(
    url: str,
    reference_url: str,
    expected: bool,
) -> None:
    assert is_same_origin(url, reference_url) is expected
