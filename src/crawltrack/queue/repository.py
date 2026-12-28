import uuid
from datetime import timedelta

from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from crawltrack.storage.models import CrawlJobURL

LEASE_DURATION_SECONDS = 120


class LeaseLostError(ValueError):
    """Raised when a worker no longer owns a URL lease."""


async def get_owned_running_url(
    session: AsyncSession,
    job_url_id: uuid.UUID,
    lease_token: uuid.UUID,
) -> CrawlJobURL:
    """Return a running URL only when the worker owns a valid lease."""

    statement = select(CrawlJobURL).where(CrawlJobURL.id == job_url_id).with_for_update()

    result = await session.execute(statement)
    job_url = result.scalar_one_or_none()

    if job_url is None:
        raise ValueError("Crawl job URL not found")

    if job_url.status != "running":
        raise LeaseLostError("URL is no longer running")

    if job_url.lease_token != lease_token:
        raise LeaseLostError("Worker does not own this URL lease")

    database_time = await session.scalar(select(func.clock_timestamp()))

    if (
        database_time is None
        or job_url.lease_expires_at is None
        or job_url.lease_expires_at <= database_time
    ):
        raise LeaseLostError("URL lease has expired")

    return job_url


async def renew_url_lease(
    session: AsyncSession,
    job_url_id: uuid.UUID,
    lease_token: uuid.UUID,
) -> bool:
    """Extend a URL lease only when the worker still owns a valid lease."""

    statement = (
        update(CrawlJobURL)
        .where(
            CrawlJobURL.id == job_url_id,
            CrawlJobURL.status == "running",
            CrawlJobURL.lease_token == lease_token,
            CrawlJobURL.lease_expires_at > func.clock_timestamp(),
        )
        .values(lease_expires_at=func.clock_timestamp() + timedelta(seconds=LEASE_DURATION_SECONDS))
        .returning(CrawlJobURL.id)
    )

    result = await session.execute(statement)
    return result.scalar_one_or_none() is not None


async def claim_next_url(
    session: AsyncSession,
    job_id: uuid.UUID,
) -> CrawlJobURL | None:
    """Claim the next eligible pending URL."""
    await recover_expired_leases(session, job_id)

    statement = (
        select(CrawlJobURL)
        .where(
            CrawlJobURL.crawl_job_id == job_id,
            CrawlJobURL.status == "pending",
            or_(
                CrawlJobURL.next_retry_at.is_(None),
                CrawlJobURL.next_retry_at <= func.now(),
            ),
        )
        .order_by(CrawlJobURL.id)
        .limit(1)
        .with_for_update(skip_locked=True)
    )

    result = await session.execute(statement)
    job_url = result.scalar_one_or_none()

    if job_url is None:
        return None

    database_time = await session.scalar(select(func.clock_timestamp()))

    if database_time is None:
        raise RuntimeError("Could not retrieve database time")

    job_url.status = "running"
    job_url.attempts += 1
    job_url.lease_token = uuid.uuid4()
    job_url.lease_expires_at = database_time + timedelta(seconds=LEASE_DURATION_SECONDS)
    job_url.next_retry_at = None

    await session.flush()
    return job_url


async def mark_url_completed(
    session: AsyncSession,
    job_url_id: uuid.UUID,
    lease_token: uuid.UUID,
) -> CrawlJobURL:
    """Mark a URL completed when the worker owns a valid lease."""

    job_url = await get_owned_running_url(
        session,
        job_url_id,
        lease_token,
    )

    job_url.status = "completed"
    job_url.lease_token = None
    job_url.lease_expires_at = None
    job_url.next_retry_at = None

    await session.flush()
    return job_url


async def mark_url_failed(
    session: AsyncSession,
    job_url_id: uuid.UUID,
    lease_token: uuid.UUID,
    error: str,
) -> CrawlJobURL:
    """Mark a URL failed when the worker owns a valid lease."""

    if not error.strip():
        raise ValueError("Error message cannot be empty")

    job_url = await get_owned_running_url(
        session,
        job_url_id,
        lease_token,
    )

    job_url.status = "failed"
    job_url.last_error = error
    job_url.lease_token = None
    job_url.lease_expires_at = None
    job_url.next_retry_at = None

    await session.flush()
    return job_url


async def mark_url_skipped(
    session: AsyncSession,
    job_url_id: uuid.UUID,
    lease_token: uuid.UUID,
    reason: str,
) -> CrawlJobURL:
    """Skip a URL when the worker owns a valid lease."""

    if not reason.strip():
        raise ValueError("Skip reason cannot be empty")

    job_url = await get_owned_running_url(
        session,
        job_url_id,
        lease_token,
    )

    job_url.status = "skipped"
    job_url.last_error = reason
    job_url.lease_token = None
    job_url.lease_expires_at = None
    job_url.next_retry_at = None

    await session.flush()
    return job_url


MAX_ATTEMPTS = 3
INITIAL_RETRY_DELAY_SECONDS = 5


async def schedule_retry(
    session: AsyncSession,
    job_url_id: uuid.UUID,
    lease_token: uuid.UUID,
    error: str,
) -> CrawlJobURL:
    """Schedule another attempt when the worker owns a valid lease."""
    if not error.strip():
        raise ValueError("Error message cannot be empty")

    job_url = await get_owned_running_url(session, job_url_id, lease_token)

    job_url.last_error = error

    if job_url.attempts >= MAX_ATTEMPTS:
        job_url.status = "failed"
        job_url.next_retry_at = None
    else:
        delay = INITIAL_RETRY_DELAY_SECONDS * (2 ** (job_url.attempts - 1))
        job_url.status = "pending"
        database_time = await session.scalar(select(func.clock_timestamp()))
        if database_time is None:
            raise RuntimeError("Could not retrieve database time")

        job_url.next_retry_at = database_time + timedelta(seconds=delay)

    job_url.lease_token = None
    job_url.lease_expires_at = None

    await session.flush()
    return job_url


async def recover_expired_leases(
    session: AsyncSession,
    job_id: uuid.UUID,
) -> int:
    """Recover expired URL leases belonging to a crawl job."""

    statement = (
        select(CrawlJobURL)
        .where(
            CrawlJobURL.crawl_job_id == job_id,
            CrawlJobURL.status == "running",
            CrawlJobURL.lease_expires_at <= func.clock_timestamp(),
        )
        .order_by(CrawlJobURL.lease_expires_at)
        .with_for_update(skip_locked=True)
    )

    result = await session.execute(statement)
    expired_urls = result.scalars().all()

    recovered_count = 0

    for job_url in expired_urls:
        job_url.last_error = "Worker lease expired"

        if job_url.attempts >= MAX_ATTEMPTS:
            job_url.status = "failed"
            job_url.next_retry_at = None
        else:
            delay = INITIAL_RETRY_DELAY_SECONDS * (2 ** (job_url.attempts - 1))
            job_url.status = "pending"
            database_time = await session.scalar(select(func.clock_timestamp()))
            if database_time is None:
                raise RuntimeError("Could not retrieve database time")

            job_url.next_retry_at = database_time + timedelta(seconds=delay)

        job_url.lease_token = None
        job_url.lease_expires_at = None
        recovered_count += 1

    await session.flush()
    return recovered_count
