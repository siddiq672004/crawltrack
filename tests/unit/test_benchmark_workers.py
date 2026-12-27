import httpx
import pytest

from benchmarks.benchmark_workers import (
    SYNTHETIC_HTML,
    create_mock_handler,
    prepare_benchmark_job,
)


def test_mock_handler_serves_robots_txt() -> None:
    handler = create_mock_handler()
    request = httpx.Request("GET", "https://example.com/robots.txt")

    response = handler(request)

    assert response.status_code == 200
    assert response.text == "User-agent: *\nAllow: /"


def test_mock_handler_serves_synthetic_html() -> None:
    handler = create_mock_handler()
    request = httpx.Request("GET", "https://example.com/page-1")

    response = handler(request)

    assert response.status_code == 200
    assert response.headers["content-type"] == "text/html; charset=utf-8"
    assert response.text == SYNTHETIC_HTML


@pytest.mark.asyncio
async def test_prepare_benchmark_job_rejects_zero_urls() -> None:
    with pytest.raises(ValueError, match="URL count must be positive"):
        await prepare_benchmark_job(0, "example.com")


@pytest.mark.asyncio
async def test_prepare_benchmark_job_rejects_negative_urls() -> None:
    with pytest.raises(ValueError, match="URL count must be positive"):
        await prepare_benchmark_job(-1, "example.com")
