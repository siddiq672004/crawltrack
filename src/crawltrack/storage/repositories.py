import uuid

# from crawltrack.storage.models import CrawlJob
from urllib.parse import urlsplit

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from crawltrack.core.url_utils import normalize_url

# from crawltrack.storage.models import CrawlJob, URL
from crawltrack.storage.models import URL, CrawlJob, CrawlJobURL


async def create_crawl_job(
    session: AsyncSession,
    seed_url: str,
) -> CrawlJob:
    """Create a new crawl job."""

    job = CrawlJob(seed_url=seed_url)

    session.add(job)

    await session.flush()

    return job


async def get_crawl_job(
    session: AsyncSession,
    job_id: uuid.UUID,
) -> CrawlJob | None:
    """Retrieve a crawl job by its ID."""

    result = await session.execute(select(CrawlJob).where(CrawlJob.id == job_id))

    return result.scalar_one_or_none()


async def register_url(
    session: AsyncSession,
    raw_url: str,
) -> URL:
    """Register a URL, avoiding duplicates safely."""

    normalized_url = normalize_url(raw_url)
    domain = urlsplit(normalized_url).hostname

    if domain is None:
        raise ValueError("URL must contain a valid hostname")

    statement = (
        insert(URL)
        .values(
            normalized_url=normalized_url,
            domain=domain,
        )
        .on_conflict_do_nothing(index_elements=[URL.normalized_url])
        .returning(URL)
    )

    result = await session.execute(statement)
    url = result.scalar_one_or_none()

    if url is not None:
        return url

    # The URL already exists. Retrieve its existing database record.
    result = await session.execute(select(URL).where(URL.normalized_url == normalized_url))

    existing_url = result.scalar_one_or_none()

    if existing_url is None:
        raise RuntimeError("URL registration failed unexpectedly")

    return existing_url


async def add_url_to_job(
    session: AsyncSession,
    job_id: uuid.UUID,
    url_id: uuid.UUID,
) -> CrawlJobURL:
    """Associate a URL with a crawl job without creating duplicates."""
    job_result = await session.execute(
        select(CrawlJob.id).where(CrawlJob.id == job_id).with_for_update(key_share=True)
    )

    if job_result.scalar_one_or_none() is None:
        raise ValueError("Crawl job not found")
    statement = (
        insert(CrawlJobURL)
        .values(
            crawl_job_id=job_id,
            url_id=url_id,
        )
        .on_conflict_do_nothing(
            index_elements=[
                CrawlJobURL.crawl_job_id,
                CrawlJobURL.url_id,
            ]
        )
        .returning(CrawlJobURL)
    )

    result = await session.execute(statement)
    job_url = result.scalar_one_or_none()

    if job_url is not None:
        return job_url

    # This job already has this URL.
    result = await session.execute(
        select(CrawlJobURL).where(
            CrawlJobURL.crawl_job_id == job_id,
            CrawlJobURL.url_id == url_id,
        )
    )

    existing = result.scalar_one_or_none()

    if existing is None:
        raise RuntimeError("Could not associate URL with crawl job")

    return existing
