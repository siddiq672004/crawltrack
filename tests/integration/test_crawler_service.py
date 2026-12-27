import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from sqlalchemy import delete, select

from crawltrack.core.job_service import (
    create_crawl_job_with_seed,
    refresh_crawl_job_status,
)
from crawltrack.crawler import service as crawler_service
from crawltrack.crawler.http_client import FetchResult, HTTPFetcher
from crawltrack.crawler.rate_limiter import DomainRateLimiter
from crawltrack.crawler.robots import RobotsChecker
from crawltrack.crawler.safe_transport import UnsafeAddressError
from crawltrack.crawler.service import process_next_url
from crawltrack.parsers.html_parser import ParsedPage
from crawltrack.queue.repository import LeaseLostError
from crawltrack.storage.database import AsyncSessionFactory
from crawltrack.storage.models import (
    URL,
    CrawlJob,
    CrawlJobURL,
    Page,
    PageSnapshot,
)
from crawltrack.storage.repositories import add_url_to_job, register_url


@pytest.mark.asyncio
async def test_claim_url_does_not_claim_when_job_is_paused() -> None:
    seed_url = "https://paused-claim-test.example.com"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job.status = "paused"
        job_id = job.id

        queue_result = await session.execute(
            select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
        )
        queue_entry = queue_result.scalar_one()
        original_retry_time = datetime.now(UTC) - timedelta(seconds=10)
        queue_entry.next_retry_at = original_retry_time

    try:
        result = await crawler_service.claim_url(job_id)

        assert result is None

        async with AsyncSessionFactory() as session:
            queue_result = await session.execute(
                select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
            )
            queue_entry = queue_result.scalar_one()

            assert queue_entry.status == "pending"
            assert queue_entry.attempts == 0
            assert queue_entry.lease_token is None
            assert queue_entry.lease_expires_at is None
            assert queue_entry.next_retry_at == original_retry_time

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_process_next_url_success() -> None:
    test_id = uuid.uuid4().hex

    seed_url = f"https://{test_id}.example.com/"
    discovered_url = f"https://{test_id}.example.com/about"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(
            session,
            seed_url,
        )
        job_id = job.id

    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            request=request,
            headers={"Content-Type": "text/html"},
            text="""
                <html>
                    <head>
                        <title>CrawlTrack Test Page</title>
                    </head>
                    <body>
                        <h1>Integration Test</h1>
                        <a href="/about">About</a>
                        <a href="https://external.example.org/">External</a>
                        <a href="http://external.example.org/">External HTTP</a>
                    </body>
                </html>
            """,
        )

    try:
        transport = httpx.MockTransport(mock_handler)
        async with HTTPFetcher(
            transport=transport,
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            result = await process_next_url(job_id, fetcher)

        assert result is True
        async with AsyncSessionFactory() as session:
            job_result = await session.get(CrawlJob, job_id)

            assert job_result is not None
            assert job_result.status == "running"

            discovered_result = await session.execute(
                select(URL).where(URL.normalized_url == discovered_url)
            )
            assert discovered_result.scalar_one_or_none() is not None
        async with HTTPFetcher(
            transport=httpx.MockTransport(mock_handler),
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            second_result = await process_next_url(job_id, fetcher)

        assert second_result is True

        async with AsyncSessionFactory() as session:
            queue_result = await session.execute(
                select(CrawlJobURL)
                .join(URL, CrawlJobURL.url_id == URL.id)
                .where(
                    CrawlJobURL.crawl_job_id == job_id,
                    URL.normalized_url == seed_url,
                )
            )

            queue_entry = queue_result.scalar_one()
            assert queue_entry.status == "completed"
            saved_job_result = await session.execute(select(CrawlJob).where(CrawlJob.id == job_id))
            saved_job = saved_job_result.scalar_one()
            assert saved_job.status == "completed"

            url_result = await session.execute(select(URL).where(URL.normalized_url == seed_url))
            url = url_result.scalar_one()

            page_result = await session.execute(select(Page).where(Page.url_id == url.id))
            page = page_result.scalar_one()

            assert page.title == "CrawlTrack Test Page"
            assert page.status_code == 200

            # Verify the first content snapshot was created.
            snapshot_result = await session.execute(
                select(PageSnapshot).where(PageSnapshot.page_id == page.id)
            )
            snapshot = snapshot_result.scalar_one()
            assert "Integration Test" in snapshot.content

            # Verify the discovered link was registered.
            discovered_result = await session.execute(
                select(URL).where(URL.normalized_url == discovered_url)
            )
            assert discovered_result.scalar_one_or_none() is not None
            external_result = await session.execute(
                select(URL).where(
                    URL.normalized_url.in_(
                        [
                            "https://external.example.org/",
                            "http://external.example.org/",
                        ]
                    )
                )
            )

            assert external_result.scalars().all() == []

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(
                delete(URL).where(URL.normalized_url.in_([seed_url, discovered_url]))
            )


@pytest.mark.asyncio
async def test_process_next_url_retries_server_error() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                request=request,
                text="User-agent: *\nDisallow:",
            )

        return httpx.Response(503, request=request)

    try:
        transport = httpx.MockTransport(mock_handler)

        # async with HTTPFetcher(transport=transport) as fetcher:
        async with HTTPFetcher(
            transport=transport,
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            result = await process_next_url(job_id, fetcher)

        assert result is False

        async with AsyncSessionFactory() as session:
            queue_result = await session.execute(
                select(CrawlJobURL)
                .join(URL, CrawlJobURL.url_id == URL.id)
                .where(
                    CrawlJobURL.crawl_job_id == job_id,
                    URL.normalized_url == seed_url,
                )
            )

            queue_entry = queue_result.scalar_one()

            assert queue_entry.status == "pending"
            assert queue_entry.attempts == 1
            assert queue_entry.last_error is not None
            assert queue_entry.next_retry_at is not None
            assert queue_entry.next_retry_at > datetime.now(UTC)

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_process_next_url_marks_parsing_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, request=request, text="<html></html>")

    def fail_parsing(_result: FetchResult) -> ParsedPage:
        raise ValueError("Simulated parsing failure")

    monkeypatch.setattr(
        crawler_service,
        "parse_fetched_page",
        fail_parsing,
    )

    try:
        transport = httpx.MockTransport(mock_handler)

        # async with HTTPFetcher(transport=transport) as fetcher:
        async with HTTPFetcher(
            transport=transport,
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            result = await process_next_url(job_id, fetcher)

        assert result is False

        async with AsyncSessionFactory() as session:
            queue_result = await session.execute(
                select(CrawlJobURL)
                .join(URL, CrawlJobURL.url_id == URL.id)
                .where(
                    CrawlJobURL.crawl_job_id == job_id,
                    URL.normalized_url == seed_url,
                )
            )

            queue_entry = queue_result.scalar_one()

            assert queue_entry.status == "failed"
            assert queue_entry.attempts == 1
            assert queue_entry.last_error == "Simulated parsing failure"

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_process_next_url_fails_on_unsafe_page_address() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                request=request,
                text="User-agent: *\nDisallow:",
            )

        raise UnsafeAddressError("Hostname resolves to non-public IP address: 127.0.0.1")

    try:
        transport = httpx.MockTransport(mock_handler)

        async with HTTPFetcher(
            transport=transport,
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            result = await process_next_url(job_id, fetcher)

        assert result is False

        async with AsyncSessionFactory() as session:
            queue_result = await session.execute(
                select(CrawlJobURL)
                .join(URL, CrawlJobURL.url_id == URL.id)
                .where(
                    CrawlJobURL.crawl_job_id == job_id,
                    URL.normalized_url == seed_url,
                )
            )

            queue_entry = queue_result.scalar_one()

            assert queue_entry.status == "failed"
            assert queue_entry.attempts == 1
            assert queue_entry.last_error is not None
            assert "non-public IP" in queue_entry.last_error
            assert queue_entry.next_retry_at is None
            assert queue_entry.lease_token is None
            assert queue_entry.lease_expires_at is None

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_process_next_url_skips_disallowed_url() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    requested_urls: list[str] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))

        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                request=request,
                text="""
                    User-agent: *
                    Disallow: /
                """,
            )

        return httpx.Response(200, request=request, text="<html></html>")

    try:
        transport = httpx.MockTransport(mock_handler)

        # async with HTTPFetcher(transport=transport) as fetcher:
        async with HTTPFetcher(
            transport=transport,
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            checker = RobotsChecker(fetcher)
            result = await process_next_url(job_id, fetcher, checker)

        assert result is False
        assert requested_urls == [f"https://{test_id}.example.com/robots.txt"]

        async with AsyncSessionFactory() as session:
            queue_result = await session.execute(
                select(CrawlJobURL)
                .join(URL, CrawlJobURL.url_id == URL.id)
                .where(
                    CrawlJobURL.crawl_job_id == job_id,
                    URL.normalized_url == seed_url,
                )
            )

            queue_entry = queue_result.scalar_one()

            assert queue_entry.status == "skipped"
            assert queue_entry.last_error == "Disallowed by robots.txt"
            assert queue_entry.lease_token is None
            assert queue_entry.lease_expires_at is None
            assert queue_entry.next_retry_at is None

            page_result = await session.execute(
                select(Page).where(Page.url_id == queue_entry.url_id)
            )
            assert page_result.scalar_one_or_none() is None

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_process_next_url_retries_robots_server_error() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    def mock_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, request=request)

    try:
        transport = httpx.MockTransport(mock_handler)

        # async with HTTPFetcher(transport=transport) as fetcher:
        async with HTTPFetcher(
            transport=transport,
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            checker = RobotsChecker(fetcher)
            result = await process_next_url(job_id, fetcher, checker)

        assert result is False

        async with AsyncSessionFactory() as session:
            queue_result = await session.execute(
                select(CrawlJobURL)
                .join(URL, CrawlJobURL.url_id == URL.id)
                .where(
                    CrawlJobURL.crawl_job_id == job_id,
                    URL.normalized_url == seed_url,
                )
            )

            queue_entry = queue_result.scalar_one()

            assert queue_entry.status == "pending"
            assert queue_entry.attempts == 1
            assert queue_entry.last_error is not None
            assert "503" in queue_entry.last_error
            assert queue_entry.next_retry_at is not None
            assert queue_entry.lease_token is None
            assert queue_entry.lease_expires_at is None

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("scenario", "expected_status"),
    [
        ("allowed", "completed"),
        ("disallowed", "skipped"),
        ("malformed", "failed"),
        ("outside_scope", "skipped"),
    ],
)
async def test_process_next_url_redirects(
    scenario: str,
    expected_status: str,
) -> None:
    test_id = uuid.uuid4().hex

    seed_url = f"https://{test_id}.example.com/"
    if scenario == "outside_scope":
        destination_url = f"https://{test_id}-target.example.com/page"
    else:
        destination_url = f"https://{test_id}.example.com/page"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    requested_urls: list[str] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        if request.url.path == "/robots.txt":
            if scenario == "disallowed":
                return httpx.Response(
                    200,
                    request=request,
                    text="User-agent: *\nDisallow: /page",
                )

            return httpx.Response(
                200,
                request=request,
                text="User-agent: *\nDisallow:",
            )
        # if request.url.path == "/robots.txt":
        #     if request.url.host == f"{test_id}-target.example.com":
        #         if scenario == "robots_unavailable":
        #             return httpx.Response(503, request=request)

        #         if scenario == "disallowed":
        #             return httpx.Response(
        #                 200,
        #                 request=request,
        #                 text="User-agent: *\nDisallow: /page",
        #             )

        #     return httpx.Response(
        #         200,
        #         request=request,
        #         text="User-agent: *\nDisallow:",
        #     )

        if str(request.url) == seed_url:
            if scenario == "malformed":
                return httpx.Response(302, request=request)

            return httpx.Response(
                302,
                request=request,
                headers={"Location": destination_url},
            )

        return httpx.Response(
            200,
            request=request,
            text="<html><title>Redirected Page</title></html>",
        )

    try:
        transport = httpx.MockTransport(mock_handler)

        # async with HTTPFetcher(transport=transport) as fetcher:
        async with HTTPFetcher(
            transport=transport,
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            checker = RobotsChecker(fetcher)
            result = await process_next_url(job_id, fetcher, checker)

        assert result is (scenario == "allowed")

        expected_requests = [
            f"https://{test_id}.example.com/robots.txt",
            seed_url,
        ]

        # if scenario != "malformed":
        #     expected_requests.append(f"https://{test_id}-target.example.com/robots.txt")

        if scenario == "allowed":
            expected_requests.append(destination_url)

        assert requested_urls == expected_requests

        async with AsyncSessionFactory() as session:
            queue_result = await session.execute(
                select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
            )

            queue_entry = queue_result.scalar_one()

            assert queue_entry.status == expected_status
            assert queue_entry.attempts == 1
            assert queue_entry.lease_token is None
            assert queue_entry.lease_expires_at is None

            page_result = await session.execute(
                select(Page).where(Page.url_id == queue_entry.url_id)
            )
            page = page_result.scalar_one_or_none()

            if scenario == "allowed":
                assert page is not None
                assert page.title == "Redirected Page"
                assert page.status_code == 200
            else:
                assert page is None
                assert queue_entry.last_error is not None

            # if scenario == "robots_unavailable":
            #     assert queue_entry.next_retry_at is not None
            #     assert queue_entry.next_retry_at > datetime.now(UTC)
            #     assert queue_entry.last_error is not None
            #     assert "503" in queue_entry.last_error
            # else:
            #     assert queue_entry.next_retry_at is None

            assert queue_entry.next_retry_at is None

            if scenario == "outside_scope":
                assert queue_entry.last_error is not None
                assert "outside crawl scope" in queue_entry.last_error

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(
                delete(URL).where(URL.normalized_url.in_([seed_url, destination_url]))
            )


@pytest.mark.asyncio
async def test_process_next_url_fails_on_oversized_robots_response() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    def mock_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/robots.txt"
        return httpx.Response(
            200,
            request=request,
            text="x" * 101,
        )

    try:
        transport = httpx.MockTransport(mock_handler)

        async with HTTPFetcher(
            transport=transport,
            rate_limiter=DomainRateLimiter(min_interval=0),
            max_response_bytes=100,
        ) as fetcher:
            result = await process_next_url(job_id, fetcher)

        assert result is False

        async with AsyncSessionFactory() as session:
            queue_result = await session.execute(
                select(CrawlJobURL)
                .join(URL, CrawlJobURL.url_id == URL.id)
                .where(
                    CrawlJobURL.crawl_job_id == job_id,
                    URL.normalized_url == seed_url,
                )
            )

            queue_entry = queue_result.scalar_one()

            assert queue_entry.status == "failed"
            assert queue_entry.attempts == 1
            assert queue_entry.last_error is not None
            assert "exceeded 100 bytes" in queue_entry.last_error

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_process_next_url_fails_on_unsafe_robots_address() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    def mock_handler(request: httpx.Request) -> httpx.Response:
        raise UnsafeAddressError("Hostname 127.0.0.1 resolves to a non-public IP address")

    try:
        transport = httpx.MockTransport(mock_handler)

        async with HTTPFetcher(
            transport=transport,
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            result = await process_next_url(job_id, fetcher)

        assert result is False

        async with AsyncSessionFactory() as session:
            queue_result = await session.execute(
                select(CrawlJobURL)
                .join(URL, CrawlJobURL.url_id == URL.id)
                .where(
                    CrawlJobURL.crawl_job_id == job_id,
                    URL.normalized_url == seed_url,
                )
            )

            queue_entry = queue_result.scalar_one()

            assert queue_entry.status == "failed"
            assert queue_entry.attempts == 1
            assert queue_entry.last_error is not None
            assert "non-public IP" in queue_entry.last_error
            assert queue_entry.next_retry_at is None
            assert queue_entry.lease_token is None
            assert queue_entry.lease_expires_at is None

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_process_next_url_skips_out_of_scope_queue_url() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"
    external_url = f"https://external-{test_id}.example.org/page"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

        seed_queue_result = await session.execute(
            select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
        )
        seed_queue_entry = seed_queue_result.scalar_one()
        seed_queue_entry.status = "completed"

        external_record = await register_url(session, external_url)
        await add_url_to_job(session, job_id, external_record.id)

    requested_urls: list[str] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        return httpx.Response(200, request=request, text="<html></html>")

    try:
        transport = httpx.MockTransport(mock_handler)

        async with HTTPFetcher(
            transport=transport,
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            result = await process_next_url(job_id, fetcher)

        assert result is False
        assert requested_urls == []

        async with AsyncSessionFactory() as session:
            queue_result = await session.execute(
                select(CrawlJobURL)
                .join(URL, CrawlJobURL.url_id == URL.id)
                .where(
                    CrawlJobURL.crawl_job_id == job_id,
                    URL.normalized_url == external_url,
                )
            )

            queue_entry = queue_result.scalar_one()

            assert queue_entry.status == "skipped"
            assert queue_entry.last_error == "URL outside crawl scope"
            assert queue_entry.lease_token is None
            assert queue_entry.lease_expires_at is None

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(
                delete(URL).where(URL.normalized_url.in_([seed_url, external_url]))
            )


@pytest.mark.asyncio
async def test_expired_final_lease_fails_parent_job() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

        queue_result = await session.execute(
            select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
        )
        queue_entry = queue_result.scalar_one()

        job.status = "running"
        queue_entry.status = "running"
        queue_entry.attempts = 3
        queue_entry.lease_token = uuid.uuid4()
        queue_entry.lease_expires_at = datetime.now(UTC) - timedelta(seconds=10)

    try:
        result = await crawler_service.claim_url(job_id)

        assert result is None

        async with AsyncSessionFactory() as session:
            job_result = await session.get(CrawlJob, job_id)
            queue_entry_result = await session.execute(
                select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
            )
            queue_entry = queue_entry_result.scalar_one()

            assert job_result is not None
            assert job_result.status == "failed"
            assert queue_entry.status == "failed"
            assert queue_entry.lease_token is None
            assert queue_entry.lease_expires_at is None

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_expired_lease_schedules_retry_and_keeps_job_running() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

        queue_result = await session.execute(
            select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
        )
        queue_entry = queue_result.scalar_one()

        job.status = "running"
        queue_entry.status = "running"
        queue_entry.attempts = 1
        queue_entry.lease_token = uuid.uuid4()
        queue_entry.lease_expires_at = datetime.now(UTC) - timedelta(seconds=10)

    try:
        result = await crawler_service.claim_url(job_id)

        assert result is None

        async with AsyncSessionFactory() as session:
            job_result = await session.get(CrawlJob, job_id)
            queue_result = await session.execute(
                select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
            )
            queue_entry = queue_result.scalar_one()

            assert job_result is not None
            assert job_result.status == "running"
            assert queue_entry.status == "pending"
            assert queue_entry.attempts == 1
            assert queue_entry.next_retry_at is not None
            assert queue_entry.next_retry_at > datetime.now(UTC)
            assert queue_entry.lease_token is None
            assert queue_entry.lease_expires_at is None

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_failed_url_does_not_fail_job_with_pending_urls() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"
    pending_url = f"https://{test_id}.example.com/pending"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

        pending_record = await register_url(session, pending_url)
        await add_url_to_job(session, job_id, pending_record.id)

        queue_result = await session.execute(
            select(CrawlJobURL)
            .join(URL, CrawlJobURL.url_id == URL.id)
            .where(
                CrawlJobURL.crawl_job_id == job_id,
                URL.normalized_url == seed_url,
            )
        )
        seed_entry = queue_result.scalar_one()

        job.status = "running"
        seed_entry.status = "failed"

    try:
        async with AsyncSessionFactory() as session, session.begin():
            await refresh_crawl_job_status(session, job_id)

        async with AsyncSessionFactory() as session:
            job_result = await session.get(CrawlJob, job_id)

            assert job_result is not None
            assert job_result.status == "running"
            async with AsyncSessionFactory() as session, session.begin():
                pending_result = await session.execute(
                    select(CrawlJobURL)
                    .join(URL, CrawlJobURL.url_id == URL.id)
                    .where(
                        CrawlJobURL.crawl_job_id == job_id,
                        URL.normalized_url == pending_url,
                    )
                )
                pending_entry = pending_result.scalar_one()
                pending_entry.status = "failed"

                await refresh_crawl_job_status(session, job_id)

            async with AsyncSessionFactory() as session:
                job_result = await session.get(CrawlJob, job_id)

                assert job_result is not None
                assert job_result.status == "failed"

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(
                delete(URL).where(URL.normalized_url.in_([seed_url, pending_url]))
            )


@pytest.mark.asyncio
async def test_job_completes_when_all_urls_are_skipped() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

        queue_result = await session.execute(
            select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
        )
        queue_entry = queue_result.scalar_one()

        job.status = "running"
        queue_entry.status = "skipped"

    try:
        async with AsyncSessionFactory() as session, session.begin():
            await refresh_crawl_job_status(session, job_id)

        async with AsyncSessionFactory() as session:
            job_result = await session.get(CrawlJob, job_id)

            assert job_result is not None
            assert job_result.status == "completed"

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_maintain_url_lease_renews_expiry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    try:
        claimed = await crawler_service.claim_url(job_id)
        assert claimed is not None

        async with AsyncSessionFactory() as session:
            queue_entry = await session.get(
                CrawlJobURL,
                claimed.job_url_id,
            )
            assert queue_entry is not None
            original_expiry = queue_entry.lease_expires_at
            assert original_expiry is not None

        monkeypatch.setattr(
            crawler_service,
            "LEASE_RENEW_INTERVAL_SECONDS",
            0.01,
        )

        heartbeat = asyncio.create_task(crawler_service.maintain_url_lease(claimed))

        await asyncio.sleep(0.05)

        heartbeat.cancel()

        with pytest.raises(asyncio.CancelledError):
            await heartbeat

        async with AsyncSessionFactory() as session:
            queue_entry = await session.get(
                CrawlJobURL,
                claimed.job_url_id,
            )

            assert queue_entry is not None
            assert queue_entry.lease_expires_at is not None
            assert queue_entry.lease_expires_at > original_expiry

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_maintain_url_lease_detects_lost_ownership(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    try:
        claimed = await crawler_service.claim_url(job_id)
        assert claimed is not None

        # Simulate another worker taking ownership.
        async with AsyncSessionFactory() as session, session.begin():
            queue_entry = await session.get(
                CrawlJobURL,
                claimed.job_url_id,
            )
            assert queue_entry is not None
            queue_entry.lease_token = uuid.uuid4()

        monkeypatch.setattr(
            crawler_service,
            "LEASE_RENEW_INTERVAL_SECONDS",
            0.01,
        )

        with pytest.raises(LeaseLostError):
            await crawler_service.maintain_url_lease(claimed)

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_process_next_url_cancels_processing_when_lease_is_lost(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    processing_started = asyncio.Event()
    processing_cancelled = asyncio.Event()

    async def fake_process_claimed_url(*args: object, **kwargs: object) -> bool:
        processing_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            processing_cancelled.set()
            raise
        return False

    async def fake_maintain_url_lease(_claimed: object) -> None:
        await processing_started.wait()
        raise LeaseLostError("Worker lost ownership of URL lease")

    monkeypatch.setattr(
        crawler_service,
        "process_claimed_url",
        fake_process_claimed_url,
    )
    monkeypatch.setattr(
        crawler_service,
        "maintain_url_lease",
        fake_maintain_url_lease,
    )

    try:
        async with HTTPFetcher(
            transport=httpx.MockTransport(lambda request: httpx.Response(200, request=request)),
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            result = await process_next_url(job_id, fetcher)

        assert result is False
        assert processing_started.is_set()
        assert processing_cancelled.is_set()

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_process_next_url_cancels_processing_on_heartbeat_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    processing_started = asyncio.Event()
    processing_cancelled = asyncio.Event()

    async def fake_process_claimed_url(*args: object, **kwargs: object) -> bool:
        processing_started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            processing_cancelled.set()
            raise
        return False

    async def fake_maintain_url_lease(_claimed: object) -> None:
        await processing_started.wait()
        raise RuntimeError("Database connection lost during heartbeat")

    monkeypatch.setattr(
        crawler_service,
        "process_claimed_url",
        fake_process_claimed_url,
    )
    monkeypatch.setattr(
        crawler_service,
        "maintain_url_lease",
        fake_maintain_url_lease,
    )

    try:
        async with HTTPFetcher(
            transport=httpx.MockTransport(lambda request: httpx.Response(200, request=request)),
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            with pytest.raises(
                RuntimeError,
                match="Database connection lost during heartbeat",
            ):
                await process_next_url(job_id, fetcher)

        assert processing_started.is_set()
        assert processing_cancelled.is_set()

        async with AsyncSessionFactory() as session:
            queue_entry = await session.scalar(
                select(CrawlJobURL).where(
                    CrawlJobURL.crawl_job_id == job_id,
                )
            )

            assert queue_entry is not None
            assert queue_entry.status == "running"
            assert queue_entry.lease_token is not None
            assert queue_entry.lease_expires_at is not None

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))
