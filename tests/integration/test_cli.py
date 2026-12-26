import asyncio
import signal
from collections.abc import Callable
from uuid import UUID

import pytest
from sqlalchemy import delete

import crawltrack.cli.main as cli_module
from crawltrack.cli.main import (
    build_parser,
    run_crawl_job,
    show_job_status,
    show_job_urls,
)
from crawltrack.core.job_service import create_crawl_job_with_seed
from crawltrack.storage.database import AsyncSessionFactory
from crawltrack.storage.models import URL, CrawlJob, CrawlJobURL


@pytest.mark.asyncio
async def test_cli_parser_recognizes_all_commands() -> None:
    parser = build_parser()

    assert parser.parse_args(["create", "https://example.com"]).command == "create"
    assert parser.parse_args(["run", "00000000-0000-0000-0000-000000000000"]).command == "run"
    assert parser.parse_args(["status", "00000000-0000-0000-0000-000000000000"]).command == "status"
    assert parser.parse_args(["urls", "00000000-0000-0000-0000-000000000000"]).command == "urls"


@pytest.mark.asyncio
async def test_show_job_status_displays_existing_job(
    capsys: pytest.CaptureFixture[str],
) -> None:
    seed_url = "https://cli-status-test.example/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    try:
        await show_job_status(job_id)

        output = capsys.readouterr().out

        assert f"Job ID: {job_id}" in output
        assert f"Seed URL: {seed_url}" in output
        assert "Status: pending" in output
        assert "Created At:" in output
    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_show_job_urls_displays_url_details(
    capsys: pytest.CaptureFixture[str],
) -> None:
    seed_url = "https://cli-urls-test.example/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    try:
        await show_job_urls(job_id)

        output = capsys.readouterr().out

        assert f"URL: {seed_url}" in output
        assert "Status: pending" in output
        assert "Attempts: 0" in output
        assert "Last Error: None" in output
    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_show_job_urls_rejects_nonexistent_job() -> None:
    nonexistent_job_id = UUID("00000000-0000-0000-0000-000000000000")

    with pytest.raises(SystemExit, match="Crawl job not found"):
        await show_job_urls(nonexistent_job_id)


@pytest.mark.asyncio
async def test_run_crawl_job_rejects_non_pending_job() -> None:
    seed_url = "https://cli-run-test.example/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job.status = "running"
        job_id = job.id

    try:
        with pytest.raises(SystemExit, match="Cannot start job"):
            await run_crawl_job(job_id)

        async with AsyncSessionFactory() as session:
            stored_job = await session.get(CrawlJob, job_id)

            assert stored_job is not None
            assert stored_job.status == "running"
    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_run_crawl_job_executes_worker_pool(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    seed_url = "https://cli-success-test.example/"
    worker_calls: list[dict[str, object]] = []

    async def fake_run_workers(**kwargs: object) -> int:
        worker_calls.append(kwargs)
        return 1

    monkeypatch.setattr(cli_module, "run_workers", fake_run_workers)
    loop = asyncio.get_running_loop()
    registered_signals: list[signal.Signals] = []
    removed_signals: list[signal.Signals] = []

    def fake_add_signal_handler(
        sig: signal.Signals,
        callback: object,
    ) -> None:
        registered_signals.append(sig)

    def fake_remove_signal_handler(sig: signal.Signals) -> bool:
        removed_signals.append(sig)
        return True

    monkeypatch.setattr(loop, "add_signal_handler", fake_add_signal_handler)
    monkeypatch.setattr(loop, "remove_signal_handler", fake_remove_signal_handler)

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    try:
        await run_crawl_job(job_id)

        output = capsys.readouterr().out

        assert "Crawl execution finished." in output
        assert "Processed URLs: 1" in output

        assert len(worker_calls) == 1
        assert worker_calls[0]["job_id"] == job_id
        assert worker_calls[0]["worker_count"] == 3
        assert registered_signals == [signal.SIGINT, signal.SIGTERM]
        assert removed_signals == registered_signals
        stop_event = worker_calls[0]["stop_event"]
        assert isinstance(stop_event, asyncio.Event)
        assert not stop_event.is_set()

        async with AsyncSessionFactory() as session:
            stored_job = await session.get(CrawlJob, job_id)

            assert stored_job is not None
            assert stored_job.status == "running"
    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_run_crawl_job_pauses_after_worker_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seed_url = "https://cli-worker-failure-test.example/"

    async def failing_run_workers(**kwargs: object) -> int:
        raise RuntimeError("Simulated worker failure")

    monkeypatch.setattr(cli_module, "run_workers", failing_run_workers)

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    try:
        with pytest.raises(RuntimeError, match="Simulated worker failure"):
            await run_crawl_job(job_id)

        async with AsyncSessionFactory() as session:
            stored_job = await session.get(CrawlJob, job_id)

            assert stored_job is not None
            assert stored_job.status == "paused"

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_run_crawl_job_pauses_after_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seed_url = "https://cli-cancellation-test.example/"

    cancellation_started = asyncio.Event()

    async def waiting_run_workers(**kwargs: object) -> int:
        cancellation_started.set()
        await asyncio.Event().wait()
        return 0

    monkeypatch.setattr(cli_module, "run_workers", waiting_run_workers)

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    try:
        task = asyncio.create_task(run_crawl_job(job_id))
        await cancellation_started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        async with AsyncSessionFactory() as session:
            stored_job = await session.get(CrawlJob, job_id)

            assert stored_job is not None
            assert stored_job.status == "paused"

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_shutdown_handlers_set_stop_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    loop = asyncio.get_running_loop()
    registered_handlers = {}

    def fake_add_signal_handler(
        sig: signal.Signals,
        callback: object,
    ) -> None:
        registered_handlers[sig] = callback

    monkeypatch.setattr(loop, "add_signal_handler", fake_add_signal_handler)

    stop_event = asyncio.Event()

    returned_loop, registered_signals = cli_module.install_shutdown_handlers(stop_event)

    assert returned_loop is loop
    assert signal.SIGINT in registered_signals
    assert signal.SIGTERM in registered_signals

    registered_handlers[signal.SIGTERM]()
    assert stop_event.is_set()


@pytest.mark.asyncio
async def test_run_crawl_job_can_pause_and_resume(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seed_url = "https://cli-pause-resume-test.example/"
    worker_calls = 0

    async def fake_run_workers(**kwargs: object) -> int:
        nonlocal worker_calls
        worker_calls += 1

        stop_event = kwargs["stop_event"]
        assert isinstance(stop_event, asyncio.Event)

        stop_event.set()
        return 1

    monkeypatch.setattr(cli_module, "run_workers", fake_run_workers)

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    try:
        for expected_calls in (1, 2):
            await run_crawl_job(job_id)

            async with AsyncSessionFactory() as session:
                stored_job = await session.get(CrawlJob, job_id)

                assert stored_job is not None
                assert stored_job.status == "paused"

            assert worker_calls == expected_calls

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_run_crawl_job_pauses_after_shutdown_signal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seed_url = "https://cli-shutdown-signal-test.example/"

    worker_started = asyncio.Event()
    release_worker = asyncio.Event()
    registered_handlers: dict[signal.Signals, Callable[[], None]] = {}

    async def waiting_run_workers(**kwargs: object) -> int:
        stop_event = kwargs["stop_event"]
        assert isinstance(stop_event, asyncio.Event)

        worker_started.set()
        await release_worker.wait()

        assert stop_event.is_set()
        return 1

    monkeypatch.setattr(cli_module, "run_workers", waiting_run_workers)

    loop = asyncio.get_running_loop()

    def fake_add_signal_handler(
        sig: signal.Signals,
        callback: Callable[[], None],
    ) -> None:
        registered_handlers[sig] = callback

    def fake_remove_signal_handler(sig: signal.Signals) -> bool:
        return True

    monkeypatch.setattr(loop, "add_signal_handler", fake_add_signal_handler)
    monkeypatch.setattr(loop, "remove_signal_handler", fake_remove_signal_handler)

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    worker_task = asyncio.create_task(run_crawl_job(job_id))

    try:
        await asyncio.wait_for(worker_started.wait(), timeout=5)

        assert signal.SIGTERM in registered_handlers

        registered_handlers[signal.SIGTERM]()

        release_worker.set()
        await asyncio.wait_for(worker_task, timeout=5)

        async with AsyncSessionFactory() as session:
            stored_job = await session.get(CrawlJob, job_id)

            assert stored_job is not None
            assert stored_job.status == "paused"

    finally:
        release_worker.set()

        if not worker_task.done():
            await worker_task

        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_run_crawl_job_rejects_concurrent_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seed_url = "https://cli-concurrent-start-test.example/"
    worker_started = asyncio.Event()
    release_worker = asyncio.Event()
    worker_calls = 0

    async def fake_run_workers(**kwargs: object) -> int:
        nonlocal worker_calls
        worker_calls += 1
        worker_started.set()
        await release_worker.wait()
        return 1

    monkeypatch.setattr(cli_module, "run_workers", fake_run_workers)

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    first_run = asyncio.create_task(run_crawl_job(job_id))

    try:
        await asyncio.wait_for(worker_started.wait(), timeout=10)

        with pytest.raises(SystemExit, match="Cannot start job"):
            await run_crawl_job(job_id)

        assert worker_calls == 1

        async with AsyncSessionFactory() as session:
            stored_job = await session.get(CrawlJob, job_id)
            assert stored_job is not None
            assert stored_job.status == "running"

        release_worker.set()
        await first_run

        assert worker_calls == 1

    finally:
        release_worker.set()

        if not first_run.done():
            await first_run

        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))
