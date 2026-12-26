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

        async with AsyncSessionFactory() as session:
            stored_job = await session.get(CrawlJob, job_id)

            assert stored_job is not None
            assert stored_job.status == "running"
    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))
