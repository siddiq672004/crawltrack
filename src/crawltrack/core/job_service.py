from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from crawltrack.core.url_utils import normalize_url
from crawltrack.storage.models import CrawlJob, CrawlJobURL
from crawltrack.storage.repositories import (
    add_url_to_job,
    create_crawl_job,
    register_url,
)


async def create_crawl_job_with_seed(
    session: AsyncSession,
    seed_url: str,
) -> CrawlJob:
    normalized_seed = normalize_url(seed_url)
    job = await create_crawl_job(session, normalized_seed)
    url = await register_url(session, normalized_seed)
    await add_url_to_job(session, job.id, url.id)
    return job


async def refresh_crawl_job_status(
    session: AsyncSession,
    job_id: UUID,
) -> str:
    """Update a crawl job's status based on its associated URL statuses."""

    job_result = await session.execute(
        select(CrawlJob)
        .where(CrawlJob.id == job_id)
        .with_for_update(key_share=True)
        .execution_options(populate_existing=True)
    )
    job = job_result.scalar_one_or_none()

    if job is None:
        raise ValueError("Crawl job not found")

    status_result = await session.execute(
        select(
            CrawlJobURL.status,
            func.count(CrawlJobURL.id),
        )
        .where(CrawlJobURL.crawl_job_id == job_id)
        .group_by(CrawlJobURL.status)
    )

    counts = {status: count for status, count in status_result.all()}

    active_count = counts.get("pending", 0) + counts.get("running", 0)

    if active_count > 0:
        if job.status != "paused":
            job.status = "running"
    elif counts.get("failed", 0) > 0:
        job.status = "failed"
    else:
        job.status = "completed"

    await session.flush()

    return job.status
