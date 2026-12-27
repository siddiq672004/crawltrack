import uuid

import pytest
from sqlalchemy import delete

from benchmarks.benchmark_workers import (
    cleanup_benchmark_job,
    prepare_benchmark_job,
)
from crawltrack.core.job_service import create_crawl_job_with_seed
from crawltrack.storage.database import AsyncSessionFactory
from crawltrack.storage.models import URL, CrawlJob
from crawltrack.storage.repositories import add_url_to_job


@pytest.mark.asyncio
async def test_cleanup_preserves_urls_used_by_other_jobs() -> None:
    base_url = f"https://{uuid.uuid4().hex}.benchmark.example.com"

    benchmark_job_id, benchmark_url_ids = await prepare_benchmark_job(
        2,
        base_url,
    )

    other_job_id = None
    other_seed_url = f"https://{uuid.uuid4().hex}.example.com/"

    try:
        shared_url_id = benchmark_url_ids[0]
        unused_url_id = benchmark_url_ids[1]

        async with AsyncSessionFactory() as session, session.begin():
            other_job = await create_crawl_job_with_seed(
                session,
                other_seed_url,
            )
            other_job_id = other_job.id

            await add_url_to_job(
                session,
                other_job_id,
                shared_url_id,
            )

        await cleanup_benchmark_job(benchmark_job_id, benchmark_url_ids)

        async with AsyncSessionFactory() as session:
            assert await session.get(CrawlJob, benchmark_job_id) is None
            assert await session.get(URL, shared_url_id) is not None
            assert await session.get(URL, unused_url_id) is None

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            if other_job_id is not None:
                await session.execute(delete(CrawlJob).where(CrawlJob.id == other_job_id))

            await session.execute(
                delete(URL).where(URL.normalized_url == other_seed_url).where(~URL.jobs.any())
            )

            await session.execute(delete(CrawlJob).where(CrawlJob.id == benchmark_job_id))

            await session.execute(
                delete(URL).where(URL.id.in_(benchmark_url_ids)).where(~URL.jobs.any())
            )
