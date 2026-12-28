import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from fastapi import BackgroundTasks
from sqlalchemy import delete, select

import crawltrack.api.app as api_module
from crawltrack.api.app import pause_crawl_job, resume_crawl_job
from crawltrack.core.job_service import create_crawl_job_with_seed
from crawltrack.crawler import service as crawler_service
from crawltrack.crawler import worker as worker_service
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

    active_fetches = 0
    max_active_fetches = 0
    two_fetches_started = asyncio.Event()
    release_fetches = asyncio.Event()

    async def mock_handler(request: httpx.Request) -> httpx.Response:
        nonlocal active_fetches, max_active_fetches

        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                request=request,
                text="User-agent: *\nAllow: /",
            )

        active_fetches += 1
        max_active_fetches = max(max_active_fetches, active_fetches)

        if active_fetches >= 2:
            two_fetches_started.set()

        try:
            await release_fetches.wait()
            return httpx.Response(
                200,
                request=request,
                headers={"Content-Type": "text/html"},
                text="<html><head><title>Test</title></head><body>Page</body></html>",
            )
        finally:
            active_fetches -= 1

    class BlockingMockTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(
            self,
            request: httpx.Request,
        ) -> httpx.Response:
            return await mock_handler(request)

    try:
        async with HTTPFetcher(
            transport=BlockingMockTransport(),
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            checker = RobotsChecker(fetcher)

            workers_task = asyncio.create_task(
                run_workers(
                    job_id,
                    worker_count=3,
                    fetcher=fetcher,
                    robots_checker=checker,
                    idle_poll_interval=0.01,
                )
            )

            try:
                await asyncio.wait_for(
                    two_fetches_started.wait(),
                    timeout=5,
                )
                assert max_active_fetches >= 2

                release_fetches.set()

                processed_count = await asyncio.wait_for(
                    workers_task,
                    timeout=10,
                )
            finally:
                release_fetches.set()

                if not workers_task.done():
                    workers_task.cancel()
                    await asyncio.gather(
                        workers_task,
                        return_exceptions=True,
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
async def test_multiple_workers_finish_active_urls_after_job_is_paused() -> None:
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
        job.status = "running"

        for url in urls[1:]:
            url_record = await register_url(session, url)
            await add_url_to_job(session, job_id, url_record.id)

    active_fetches = 0
    two_fetches_started = asyncio.Event()
    release_fetches = asyncio.Event()
    fetched_paths: set[str] = set()

    async def mock_handler(request: httpx.Request) -> httpx.Response:
        nonlocal active_fetches

        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                request=request,
                text="User-agent: *\nAllow: /",
            )

        active_fetches += 1
        fetched_paths.add(request.url.path)

        if active_fetches == 2:
            two_fetches_started.set()

        try:
            await release_fetches.wait()
            return httpx.Response(
                200,
                request=request,
                headers={"Content-Type": "text/html"},
                text="<html><head><title>Test</title></head><body>Page</body></html>",
            )
        finally:
            active_fetches -= 1

    class BlockingMockTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(
            self,
            request: httpx.Request,
        ) -> httpx.Response:
            return await mock_handler(request)

    workers_task = None

    try:
        async with HTTPFetcher(
            transport=BlockingMockTransport(),
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            checker = RobotsChecker(fetcher)

            workers_task = asyncio.create_task(
                run_workers(
                    job_id,
                    worker_count=2,
                    fetcher=fetcher,
                    robots_checker=checker,
                    idle_poll_interval=0.01,
                )
            )

            await asyncio.wait_for(two_fetches_started.wait(), timeout=5)

            pause_response = await pause_crawl_job(job_id)
            assert pause_response.status == "paused"

            assert len(fetched_paths) == 2

            release_fetches.set()

            processed_count = await asyncio.wait_for(
                workers_task,
                timeout=10,
            )

        assert processed_count == 2

        async with AsyncSessionFactory() as session:
            job = await session.get(CrawlJob, job_id)

            assert job is not None
            assert job.status == "paused"

            queue_result = await session.execute(
                select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
            )
            entries = queue_result.scalars().all()

            assert len(entries) == 4

            completed_entries = [entry for entry in entries if entry.status == "completed"]
            pending_entries = [entry for entry in entries if entry.status == "pending"]

            assert len(completed_entries) == 2
            assert len(pending_entries) == 2
            assert all(entry.attempts == 1 for entry in completed_entries)
            assert all(entry.attempts == 0 for entry in pending_entries)
            assert all(entry.lease_token is None for entry in entries)

    finally:
        release_fetches.set()

        if workers_task is not None and not workers_task.done():
            workers_task.cancel()
            await asyncio.gather(workers_task, return_exceptions=True)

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


@pytest.mark.asyncio
async def test_worker_stops_when_job_is_paused() -> None:
    seed_url = "https://paused-worker-test.example/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job.status = "paused"
        job_id = job.id

    transport = httpx.MockTransport(
        lambda request: httpx.Response(
            200,
            request=request,
            text="User-agent: *\nAllow: /",
        )
    )

    try:
        async with HTTPFetcher(transport=transport) as fetcher:
            robots_checker = RobotsChecker(fetcher)

            processed_count = await asyncio.wait_for(
                run_worker(
                    job_id,
                    fetcher,
                    robots_checker,
                    idle_poll_interval=0.01,
                ),
                timeout=2,
            )

        async with AsyncSessionFactory() as session:
            queue_entry = await session.scalar(
                select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
            )

            assert queue_entry is not None
            assert queue_entry.status == "pending"
            assert queue_entry.attempts == 0
            assert processed_count == 0

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_worker_finishes_active_url_after_shutdown_requested() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"
    pending_url = f"https://{test_id}.example.com/pending"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

        pending_record = await register_url(session, pending_url)
        await add_url_to_job(session, job_id, pending_record.id)

    fetch_started = asyncio.Event()
    release_fetch = asyncio.Event()
    fetched_paths: list[str] = []
    stop_event = asyncio.Event()

    async def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                request=request,
                text="User-agent: *\nAllow: /",
            )

        fetched_paths.append(request.url.path)
        fetch_started.set()
        await release_fetch.wait()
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

            worker_task = asyncio.create_task(
                run_worker(
                    job_id,
                    fetcher,
                    checker,
                    idle_poll_interval=0.01,
                    stop_event=stop_event,
                )
            )

            await asyncio.wait_for(fetch_started.wait(), timeout=5)

            async with AsyncSessionFactory() as session:
                entries_result = await session.execute(
                    select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
                )
                entries = entries_result.scalars().all()

                running_entries = [entry for entry in entries if entry.status == "running"]
                pending_entries = [entry for entry in entries if entry.status == "pending"]

                assert len(running_entries) == 1
                assert running_entries[0].attempts == 1
                assert running_entries[0].lease_token is not None
                assert len(pending_entries) == 1

            stop_event.set()
            release_fetch.set()
            processed_count = await asyncio.wait_for(worker_task, timeout=5)

        async with AsyncSessionFactory() as session:
            entries_result = await session.execute(
                select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
            )
            entries = entries_result.scalars().all()

            statuses = {entry.url_id: entry.status for entry in entries}

            seed_record = await session.scalar(select(URL).where(URL.normalized_url == seed_url))
            pending_record = await session.scalar(
                select(URL).where(URL.normalized_url == pending_url)
            )

            assert seed_record is not None
            assert pending_record is not None
            assert len(fetched_paths) == 1
            active_record = seed_record if fetched_paths[0] == "/" else pending_record
            other_record = pending_record if active_record is seed_record else seed_record
            assert statuses[active_record.id] == "completed"
            assert statuses[other_record.id] == "pending"
            assert processed_count == 1

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(
                delete(URL).where(URL.normalized_url.in_([seed_url, pending_url]))
            )


@pytest.mark.asyncio
async def test_worker_finishes_active_url_after_job_is_paused() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"
    pending_url = f"https://{test_id}.example.com/pending"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job.status = "running"
        job_id = job.id

        pending_record = await register_url(session, pending_url)
        await add_url_to_job(session, job_id, pending_record.id)

    fetch_started = asyncio.Event()
    release_fetch = asyncio.Event()
    fetched_paths: list[str] = []

    async def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                request=request,
                text="User-agent: *\nAllow: /",
            )

        fetched_paths.append(request.url.path)
        fetch_started.set()
        await release_fetch.wait()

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

            worker_task = asyncio.create_task(
                run_worker(
                    job_id,
                    fetcher,
                    checker,
                    idle_poll_interval=0.01,
                )
            )

            await asyncio.wait_for(fetch_started.wait(), timeout=5)

            pause_response = await pause_crawl_job(job_id)
            assert pause_response.status == "paused"

            release_fetch.set()
            processed_count = await asyncio.wait_for(worker_task, timeout=5)

        async with AsyncSessionFactory() as session:
            entries_result = await session.execute(
                select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
            )
            entries = entries_result.scalars().all()

            statuses = {entry.url_id: entry.status for entry in entries}

            seed_record = await session.scalar(select(URL).where(URL.normalized_url == seed_url))
            pending_record = await session.scalar(
                select(URL).where(URL.normalized_url == pending_url)
            )
            job = await session.get(CrawlJob, job_id)

            assert seed_record is not None
            assert pending_record is not None
            assert job is not None

            assert job.status == "paused"
            assert len(fetched_paths) == 1

            active_record = seed_record if fetched_paths[0] == "/" else pending_record
            other_record = pending_record if active_record is seed_record else seed_record

            assert statuses[active_record.id] == "completed"
            assert statuses[other_record.id] == "pending"
            assert processed_count == 1

    finally:
        release_fetch.set()
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(
                delete(URL).where(URL.normalized_url.in_([seed_url, pending_url]))
            )


@pytest.mark.asyncio
async def test_replacement_worker_recovers_crashed_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    fetch_started = asyncio.Event()
    page_fetch_count = 0

    async def mock_handler(request: httpx.Request) -> httpx.Response:
        nonlocal page_fetch_count

        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                request=request,
                text="User-agent: *\nAllow: /",
            )

        page_fetch_count += 1

        if page_fetch_count == 1:
            fetch_started.set()
            await asyncio.Event().wait()

        return httpx.Response(
            200,
            request=request,
            headers={"Content-Type": "text/html"},
            text="<html><head><title>Recovered</title></head><body>Page</body></html>",
        )

    try:
        async with HTTPFetcher(
            transport=httpx.MockTransport(mock_handler),
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            checker = RobotsChecker(fetcher)

            worker1_task = asyncio.create_task(
                run_worker(
                    job_id,
                    fetcher,
                    checker,
                    idle_poll_interval=0.01,
                )
            )

            await asyncio.wait_for(fetch_started.wait(), timeout=5)

            worker1_task.cancel()

            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(worker1_task, timeout=5)

            async with AsyncSessionFactory() as session:
                entry = await session.scalar(
                    select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
                )

                assert entry is not None
                assert entry.status == "running"
                assert entry.attempts == 1
                assert entry.lease_token is not None

                job_url_id = entry.id

            async with AsyncSessionFactory() as session, session.begin():
                entry = await session.get(CrawlJobURL, job_url_id)

                assert entry is not None
                entry.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)

            monkeypatch.setattr(
                "crawltrack.queue.repository.INITIAL_RETRY_DELAY_SECONDS",
                0,
            )

            processed_count = await run_worker(
                job_id,
                fetcher,
                checker,
                idle_poll_interval=0.01,
            )

        assert processed_count == 1
        assert page_fetch_count == 2

        async with AsyncSessionFactory() as session:
            job = await session.get(CrawlJob, job_id)
            entry = await session.get(CrawlJobURL, job_url_id)

            assert job is not None
            assert job.status == "completed"

            assert entry is not None
            assert entry.status == "completed"
            assert entry.attempts == 2
            assert entry.lease_token is None
            assert entry.lease_expires_at is None

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_run_workers_cancels_other_workers_on_unexpected_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    failure_waiting = asyncio.Event()
    other_worker_started = asyncio.Event()
    other_worker_cancelled = asyncio.Event()

    async def fake_process_next_url(
        *args: object,
        **kwargs: object,
    ) -> bool | None:
        if not failure_waiting.is_set():
            failure_waiting.set()
            await other_worker_started.wait()
            raise RuntimeError("Unexpected worker failure")

        other_worker_started.set()

        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            other_worker_cancelled.set()
            raise

        return None

    monkeypatch.setattr(
        worker_service,
        "process_next_url",
        fake_process_next_url,
    )

    async with HTTPFetcher(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, request=request)),
        rate_limiter=DomainRateLimiter(min_interval=0),
    ) as fetcher:
        checker = RobotsChecker(fetcher)

        with pytest.raises(ExceptionGroup) as exc_info:
            await run_workers(
                uuid.uuid4(),
                worker_count=2,
                fetcher=fetcher,
                robots_checker=checker,
                idle_poll_interval=0.01,
            )

    assert len(exc_info.value.exceptions) == 1
    assert isinstance(exc_info.value.exceptions[0], RuntimeError)
    assert str(exc_info.value.exceptions[0]) == "Unexpected worker failure"
    assert other_worker_started.is_set()
    assert other_worker_cancelled.is_set()


@pytest.mark.asyncio
async def test_resume_crawl_job_processes_only_pending_urls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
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
        job.status = "paused"

        for url in urls[1:]:
            url_record = await register_url(session, url)
            await add_url_to_job(session, job_id, url_record.id)

        result = await session.execute(
            select(CrawlJobURL)
            .join(URL, URL.id == CrawlJobURL.url_id)
            .where(
                CrawlJobURL.crawl_job_id == job_id,
                URL.normalized_url.in_(urls[:2]),
            )
        )
        previously_completed = result.scalars().all()

        assert len(previously_completed) == 2

        for entry in previously_completed:
            entry.status = "completed"
            entry.attempts = 1

    fetched_paths: list[str] = []

    def mock_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                request=request,
                text="User-agent: *\nAllow: /",
            )

        fetched_paths.append(request.url.path)

        return httpx.Response(
            200,
            request=request,
            headers={"Content-Type": "text/html"},
            text="<html><head><title>Test</title></head><body>Page</body></html>",
        )

    async def mocked_execute_crawl_job(
        resumed_job_id: uuid.UUID,
        worker_count: int = 3,
    ) -> int:
        async with HTTPFetcher(
            transport=httpx.MockTransport(mock_handler),
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            checker = RobotsChecker(fetcher)

            return await run_workers(
                resumed_job_id,
                worker_count=2,
                fetcher=fetcher,
                robots_checker=checker,
                idle_poll_interval=0.01,
            )

    monkeypatch.setattr(
        api_module,
        "execute_crawl_job",
        mocked_execute_crawl_job,
    )

    background_tasks = BackgroundTasks()

    try:
        response = await resume_crawl_job(job_id, background_tasks)

        assert response.status == "running"
        assert job_id in api_module._active_crawl_jobs

        await asyncio.wait_for(background_tasks(), timeout=10)

        assert sorted(fetched_paths) == ["/page-2", "/page-3"]

        async with AsyncSessionFactory() as session:
            job = await session.get(CrawlJob, job_id)

            assert job is not None
            assert job.status == "completed"

            result = await session.execute(
                select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
            )
            entries = result.scalars().all()

            assert len(entries) == 4
            assert all(entry.status == "completed" for entry in entries)
            assert all(entry.attempts == 1 for entry in entries)
            assert all(entry.lease_token is None for entry in entries)

        assert job_id not in api_module._active_crawl_jobs

    finally:
        api_module._active_crawl_jobs.discard(job_id)

        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url.in_(urls)))


@pytest.mark.asyncio
async def test_lost_lease_cancels_active_url_processing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    processing_started = asyncio.Event()
    processing_cancelled = asyncio.Event()

    async def fake_claim_url(job_id: uuid.UUID) -> crawler_service.ClaimedURL:
        return crawler_service.ClaimedURL(
            job_url_id=uuid.uuid4(),
            url_id=uuid.uuid4(),
            url="https://lease-loss.example.com/",
            seed_url="https://lease-loss.example.com/",
            lease_token=uuid.uuid4(),
        )

    async def fake_process_claimed_url(
        *args: object,
        **kwargs: object,
    ) -> bool:
        processing_started.set()

        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            processing_cancelled.set()
            raise

        return True

    async def fake_maintain_url_lease(
        claimed: crawler_service.ClaimedURL,
    ) -> None:
        await processing_started.wait()
        raise crawler_service.LeaseLostError("Worker lost ownership")

    monkeypatch.setattr(crawler_service, "claim_url", fake_claim_url)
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

    result = await crawler_service.process_next_url(
        uuid.uuid4(),
        fetcher=None,  # type: ignore[arg-type]
    )

    assert result is False
    assert processing_started.is_set()
    assert processing_cancelled.is_set()
