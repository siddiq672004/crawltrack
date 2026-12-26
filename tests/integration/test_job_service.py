import asyncio
import uuid
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from crawltrack.core.job_service import (
    create_crawl_job_with_seed,
    refresh_crawl_job_status,
)
from crawltrack.storage.database import AsyncSessionFactory, engine
from crawltrack.storage.models import URL, CrawlJob, CrawlJobURL
from crawltrack.storage.repositories import add_url_to_job, register_url


@pytest_asyncio.fixture
async def db_session() -> AsyncIterator[AsyncSession]:
    """Provide a database session that rolls back after each test."""
    async with engine.connect() as connection:
        transaction = await connection.begin()

        async with AsyncSession(
            bind=connection,
            expire_on_commit=False,
        ) as session:
            yield session

        await transaction.rollback()


@pytest.mark.asyncio
async def test_create_crawl_job_with_seed(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "HTTPS://Example.com:443/#home",
    )

    assert job.seed_url == "https://example.com/"
    assert job.status == "pending"

    # Verify that the seed URL was registered.
    url_result = await db_session.execute(
        select(URL).where(URL.normalized_url == "https://example.com/")
    )
    url = url_result.scalar_one()

    # Verify that the URL is associated with this job.
    association_result = await db_session.execute(
        select(CrawlJobURL).where(
            CrawlJobURL.crawl_job_id == job.id,
            CrawlJobURL.url_id == url.id,
        )
    )
    association = association_result.scalar_one()

    assert association.status == "pending"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("queue_status", "expected_job_status"),
    [
        ("pending", "running"),
        ("running", "running"),
        ("completed", "completed"),
        ("skipped", "completed"),
        ("failed", "failed"),
    ],
)
async def test_refresh_crawl_job_status(
    db_session: AsyncSession,
    queue_status: str,
    expected_job_status: str,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://example.com/",
    )

    result = await db_session.execute(select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job.id))
    queue_entry = result.scalar_one()

    # Simulate a job that has already started.
    job.status = "running"
    queue_entry.status = queue_status
    await db_session.flush()

    updated_status = await refresh_crawl_job_status(db_session, job.id)

    assert updated_status == expected_job_status
    assert job.status == expected_job_status


@pytest.mark.asyncio
async def test_concurrent_workers_refresh_same_job_status() -> None:
    test_id = uuid.uuid4().hex
    seed_url = f"https://{test_id}.example.com/"
    worker_urls = [
        f"https://{test_id}.example.com/worker-1",
        f"https://{test_id}.example.com/worker-2",
    ]

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job_id = job.id

    async def worker(url: str) -> str:
        async with AsyncSessionFactory() as session, session.begin():
            url_record = await register_url(session, url)
            await add_url_to_job(session, job_id, url_record.id)
            return await refresh_crawl_job_status(session, job_id)

    try:
        results = await asyncio.wait_for(
            asyncio.gather(*(worker(url) for url in worker_urls)),
            timeout=10,
        )

        assert results == ["running", "running"]

        async with AsyncSessionFactory() as session:
            job = await session.get(CrawlJob, job_id)
            assert job is not None
            assert job.status == "running"

            queue_result = await session.execute(
                select(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id)
            )
            assert len(queue_result.scalars().all()) == 3

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(
                delete(URL).where(URL.normalized_url.in_([seed_url, *worker_urls]))
            )


@pytest.mark.asyncio
async def test_refresh_preserves_paused_job(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://example.com/",
    )

    job.status = "paused"
    await db_session.flush()

    updated_status = await refresh_crawl_job_status(
        db_session,
        job.id,
    )

    assert updated_status == "paused"
    assert job.status == "paused"
