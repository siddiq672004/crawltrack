import asyncio
import uuid

import httpx
import pytest
from sqlalchemy import delete, select

from crawltrack.core.job_service import create_crawl_job_with_seed
from crawltrack.crawler.http_client import HTTPFetcher
from crawltrack.crawler.rate_limiter import DomainRateLimiter
from crawltrack.crawler.robots import RobotsChecker
from crawltrack.crawler.worker import run_worker, run_workers
from crawltrack.storage.database import AsyncSessionFactory
from crawltrack.storage.models import URL, CrawlJob, CrawlJobURL
from crawltrack.storage.repositories import add_url_to_job, register_url


@pytest.mark.asyncio
async def test_worker_processes_entire_crawl_job() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"
    discovered_url = f"https://{test_id}.example.com/about"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                request=request,
                text="User-agent: *\nAllow: /",
            )

        if request.url.path == "/about":
            return httpx.Response(
                200,
                request=request,
                headers={"Content-Type": "text/html"},
                text="<html><head><title>About</title></head><body>About page</body></html>",
            )

        return httpx.Response(
            200,
            request=request,
            headers={"Content-Type": "text/html"},
            text='<html><head><title>Home</title></head><body><a href="/about">About</a></body></html>',
        )

    try:
        async with HTTPFetcher(
            transport=httpx.MockTransport(mock_handler),
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            checker = RobotsChecker(fetcher)

            processed_count = await run_worker(
                job_id,
                fetcher,
                checker,
                idle_poll_interval=0.01,
            )

        assert processed_count == 2

        async with AsyncSessionFactory() as session:
            job = await session.get(CrawlJob, job_id)

            assert job is not None
            assert job.status == "completed"

            queue_result = await session.execute(
                select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
            )
            queue_entries = queue_result.scalars().all()

            assert len(queue_entries) == 2
            assert all(entry.status == "completed" for entry in queue_entries)

            discovered_result = await session.execute(
                select(URL).where(URL.normalized_url == discovered_url)
            )
            assert discovered_result.scalar_one_or_none() is not None

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(
                delete(URL).where(URL.normalized_url.in_([seed_url, discovered_url]))
            )


@pytest.mark.asyncio
async def test_multiple_workers_process_same_job() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"
    urls = [
        seed_url,
        f"https://{test_id}.example.com/page-1",
        f"https://{test_id}.example.com/page-2",
        f"https://{test_id}.example.com/page-3",
    ]

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

        for url in urls[1:]:
            url_record = await register_url(session, url)
            await add_url_to_job(session, job_id, url_record.id)

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                request=request,
                text="User-agent: *\nAllow: /",
            )

        return httpx.Response(
            200,
            request=request,
            headers={"Content-Type": "text/html"},
            text="<html><head><title>Test</title></head><body>Page</body></html>",
        )

    try:
        async with HTTPFetcher(
            transport=httpx.MockTransport(mock_handler),
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            checker = RobotsChecker(fetcher)

            processed_count = await run_workers(
                job_id,
                worker_count=3,
                fetcher=fetcher,
                robots_checker=checker,
                idle_poll_interval=0.01,
            )

        assert processed_count == 4

        async with AsyncSessionFactory() as session:
            job = await session.get(CrawlJob, job_id)

            assert job is not None
            assert job.status == "completed"

            queue_result = await session.execute(
                select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
            )
            entries = queue_result.scalars().all()

            assert len(entries) == 4
            assert all(entry.status == "completed" for entry in entries)

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url.in_(urls)))


@pytest.mark.asyncio
async def test_worker_stops_before_claiming_work_when_shutdown_requested() -> None:
    stop_event = asyncio.Event()
    stop_event.set()

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(
            session,
            "https://shutdown-test.example/",
        )
        job_id = job.id

    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, text="User-agent: *\nAllow: /\n")
    )

    async with HTTPFetcher(transport=transport) as fetcher:
        robots_checker = RobotsChecker(fetcher)

        processed_count = await run_worker(
            job_id,
            fetcher,
            robots_checker,
            idle_poll_interval=0.01,
            stop_event=stop_event,
        )

    async with AsyncSessionFactory() as session:
        queue_entry = await session.scalar(
            select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
        )

        assert queue_entry is not None
        assert queue_entry.status == "pending"
        assert processed_count == 0

    async with AsyncSessionFactory() as session, session.begin():
        await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
        await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
        await session.execute(
            delete(URL).where(URL.normalized_url == "https://shutdown-test.example/")
        )
