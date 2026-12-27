import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from crawltrack.core.job_service import create_crawl_job_with_seed
from crawltrack.queue.repository import (
    LeaseLostError,
    claim_next_url,
    mark_url_completed,
    mark_url_failed,
    mark_url_skipped,
    recover_expired_leases,
    renew_url_lease,
    schedule_retry,
)
from crawltrack.storage.database import engine
from crawltrack.storage.models import CrawlJob, CrawlJobURL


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
async def test_claim_next_url(
    db_session: AsyncSession,
) -> None:
    # Create a job with one pending seed URL.
    job = await create_crawl_job_with_seed(
        db_session,
        "https://queue-test.example.com",
    )

    # Claim the pending URL.
    claimed = await claim_next_url(db_session, job.id)

    assert claimed is not None
    assert claimed.lease_token is not None
    assert claimed.status == "running"
    assert claimed.attempts == 1
    assert claimed.lease_token is not None
    assert claimed.lease_expires_at is not None
    assert claimed.next_retry_at is None

    # The same URL should not be claimed again.
    second_claim = await claim_next_url(db_session, job.id)

    assert second_claim is None


@pytest.mark.asyncio
async def test_concurrent_workers_claim_different_urls() -> None:
    # Create a job with two URLs.
    async with AsyncSession(engine, expire_on_commit=False) as setup_session:
        job = await create_crawl_job_with_seed(
            setup_session,
            "https://concurrency-test.example.com",
        )

        from crawltrack.storage.repositories import add_url_to_job, register_url

        second_url = await register_url(
            setup_session,
            "https://concurrency-test.example.com/second",
        )
        await add_url_to_job(setup_session, job.id, second_url.id)

        await setup_session.commit()
        job_id = job.id

    try:
        # Use two independent database sessions.
        async with (
            AsyncSession(engine, expire_on_commit=False) as worker1,
            AsyncSession(engine, expire_on_commit=False) as worker2,
        ):
            first_claim, second_claim = await asyncio.gather(
                claim_next_url(worker1, job_id),
                claim_next_url(worker2, job_id),
            )

            assert first_claim is not None
            assert second_claim is not None
            assert first_claim.id != second_claim.id

            await worker1.commit()
            await worker2.commit()
    finally:
        async with AsyncSession(engine) as cleanup_session:
            test_job = await cleanup_session.get(CrawlJob, job_id)
            if test_job is not None:
                await cleanup_session.delete(test_job)
                await cleanup_session.commit()


@pytest.mark.asyncio
async def test_concurrent_workers_recover_expired_lease() -> None:
    seed_url = f"https://{uuid.uuid4().hex}.example.com"

    async with AsyncSession(engine, expire_on_commit=False) as setup_session:
        job = await create_crawl_job_with_seed(setup_session, seed_url)
        claimed = await claim_next_url(setup_session, job.id)

        assert claimed is not None
        assert claimed.lease_token is not None

        job_id = job.id
        job_url_id = claimed.id

        claimed.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)
        await setup_session.commit()

    try:
        async with (
            AsyncSession(engine, expire_on_commit=False) as worker1,
            AsyncSession(engine, expire_on_commit=False) as worker2,
        ):
            first_result, second_result = await asyncio.gather(
                recover_expired_leases(worker1, job_id),
                recover_expired_leases(worker2, job_id),
            )

            await worker1.commit()
            await worker2.commit()

        assert first_result + second_result == 1

        async with AsyncSession(engine, expire_on_commit=False) as verification:
            recovered = await verification.get(CrawlJobURL, job_url_id)

            assert recovered is not None
            assert recovered.status == "pending"
            assert recovered.last_error == "Worker lease expired"
            assert recovered.lease_token is None
            assert recovered.lease_expires_at is None
            assert recovered.next_retry_at is not None

    finally:
        async with AsyncSession(engine) as cleanup_session:
            from crawltrack.storage.models import CrawlJob

            test_job = await cleanup_session.get(CrawlJob, job_id)
            if test_job is not None:
                await cleanup_session.delete(test_job)
                await cleanup_session.commit()


@pytest.mark.asyncio
async def test_mark_url_completed(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://completed-test.example.com",
    )

    claimed = await claim_next_url(db_session, job.id)

    assert claimed is not None
    assert claimed.lease_token is not None

    completed = await mark_url_completed(
        db_session,
        claimed.id,
        claimed.lease_token,
    )

    assert completed.status == "completed"
    assert completed.lease_token is None
    assert completed.lease_expires_at is None


@pytest.mark.asyncio
async def test_wrong_lease_token_is_rejected(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://wrong-lease-test.example.com",
    )

    claimed = await claim_next_url(db_session, job.id)

    assert claimed is not None
    assert claimed.lease_token is not None

    with pytest.raises(LeaseLostError, match="Worker does not own"):
        await mark_url_completed(
            db_session,
            claimed.id,
            uuid.uuid4(),
        )


@pytest.mark.asyncio
async def test_expired_lease_is_rejected(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://expired-lease-test.example.com",
    )

    claimed = await claim_next_url(db_session, job.id)

    assert claimed is not None
    assert claimed.lease_token is not None

    claimed.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)
    await db_session.flush()

    with pytest.raises(LeaseLostError, match="URL lease has expired"):
        await mark_url_completed(
            db_session,
            claimed.id,
            claimed.lease_token,
        )


@pytest.mark.asyncio
async def test_recover_expired_lease(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://recover-lease-test.example.com",
    )

    claimed = await claim_next_url(db_session, job.id)

    assert claimed is not None
    assert claimed.lease_token is not None

    # Simulate a worker crashing while holding the lease.
    claimed.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)
    await db_session.flush()

    # Claiming another URL triggers expired-lease recovery.
    next_claim = await claim_next_url(db_session, job.id)

    assert next_claim is None
    assert claimed.status == "pending"
    assert claimed.last_error == "Worker lease expired"
    assert claimed.next_retry_at is not None
    assert claimed.next_retry_at > datetime.now(UTC)
    assert claimed.lease_token is None
    assert claimed.lease_expires_at is None


@pytest.mark.asyncio
async def test_another_worker_recovers_expired_lease() -> None:
    seed_url = "https://replacement-worker-test.example.com"

    async with AsyncSession(engine, expire_on_commit=False) as setup_session:
        job = await create_crawl_job_with_seed(setup_session, seed_url)
        await setup_session.commit()
        job_id = job.id

    try:
        # Worker 1 claims the URL and then crashes.
        async with AsyncSession(engine, expire_on_commit=False) as worker1:
            claimed = await claim_next_url(worker1, job_id)

            assert claimed is not None
            assert claimed.lease_token is not None

            job_url_id = claimed.id
            old_lease_token = claimed.lease_token

            claimed.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)
            await worker1.commit()

        # Worker 2 detects and recovers the expired lease.
        async with AsyncSession(engine, expire_on_commit=False) as worker2:
            next_claim = await claim_next_url(worker2, job_id)

            assert next_claim is None

            recovered = await worker2.get(
                CrawlJobURL,
                job_url_id,
            )

            assert recovered is not None
            assert recovered.status == "pending"
            assert recovered.last_error == "Worker lease expired"
            assert recovered.lease_token is None
            assert recovered.lease_expires_at is None
            assert recovered.next_retry_at is not None

            recovered.next_retry_at = datetime.now(UTC) - timedelta(seconds=1)

            await worker2.commit()
        async with AsyncSession(engine, expire_on_commit=False) as worker1:
            with pytest.raises(LeaseLostError, match="URL is no longer running"):
                await mark_url_completed(
                    worker1,
                    job_url_id,
                    old_lease_token,
                )
        async with AsyncSession(engine, expire_on_commit=False) as worker2:
            replacement_claim = await claim_next_url(worker2, job_id)

            assert replacement_claim is not None
            assert replacement_claim.id == job_url_id
            assert replacement_claim.status == "running"
            assert replacement_claim.attempts == 2
            assert replacement_claim.lease_token is not None
            assert replacement_claim.lease_token != old_lease_token

            new_lease_token = replacement_claim.lease_token

            await worker2.commit()
        async with AsyncSession(engine, expire_on_commit=False) as worker1:
            with pytest.raises(LeaseLostError, match="Worker does not own"):
                await mark_url_completed(
                    worker1,
                    job_url_id,
                    old_lease_token,
                )

        async with AsyncSession(engine, expire_on_commit=False) as worker2:
            await mark_url_completed(
                worker2,
                job_url_id,
                new_lease_token,
            )

            completed = await worker2.get(CrawlJobURL, job_url_id)

            assert completed is not None
            assert completed.status == "completed"
            assert completed.attempts == 2
            assert completed.lease_token is None
            assert completed.lease_expires_at is None

            await worker2.commit()

    finally:
        async with AsyncSession(engine) as cleanup_session:
            from crawltrack.storage.models import CrawlJob

            test_job = await cleanup_session.get(CrawlJob, job_id)
            if test_job is not None:
                await cleanup_session.delete(test_job)
                await cleanup_session.commit()


@pytest.mark.asyncio
async def test_recovery_fails_url_after_max_attempts(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://recover-max-attempts.example.com",
    )

    claimed = await claim_next_url(db_session, job.id)

    assert claimed is not None
    assert claimed.lease_token is not None

    # Simulate a worker crashing on its final permitted attempt.
    claimed.attempts = 3
    claimed.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)
    await db_session.flush()

    next_claim = await claim_next_url(db_session, job.id)

    assert next_claim is None
    assert claimed.status == "failed"
    assert claimed.last_error == "Worker lease expired"
    assert claimed.next_retry_at is None
    assert claimed.lease_token is None
    assert claimed.lease_expires_at is None


@pytest.mark.asyncio
async def test_mark_url_failed(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://failed-test.example.com",
    )

    claimed = await claim_next_url(db_session, job.id)

    assert claimed is not None
    assert claimed.lease_token is not None

    failed = await mark_url_failed(
        db_session,
        claimed.id,
        claimed.lease_token,
        "Connection timeout",
    )

    assert failed.status == "failed"
    assert failed.last_error == "Connection timeout"
    assert failed.lease_token is None
    assert failed.lease_expires_at is None

    # with pytest.raises(ValueError, match="Only running URLs"):
    #     await mark_url_failed(
    #         db_session,
    #         claimed.id,
    #         "Another error",
    #     )
    with pytest.raises(LeaseLostError, match="URL is no longer running"):
        await mark_url_failed(
            db_session,
            claimed.id,
            claimed.lease_token,
            "Another error",
        )


@pytest.mark.asyncio
async def test_retry_waits_until_scheduled_time(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://retry-test.example.com",
    )

    claimed = await claim_next_url(db_session, job.id)
    assert claimed is not None
    assert claimed.lease_token is not None
    assert claimed.attempts == 1

    retried = await schedule_retry(
        db_session,
        claimed.id,
        claimed.lease_token,
        "Connection timeout",
    )

    assert retried.status == "pending"
    assert retried.last_error == "Connection timeout"
    assert retried.next_retry_at is not None
    assert retried.next_retry_at > datetime.now(UTC)
    assert retried.lease_token is None
    assert retried.lease_expires_at is None

    # Retry is scheduled in the future, so it cannot be claimed yet.
    premature_claim = await claim_next_url(db_session, job.id)
    assert premature_claim is None

    # Simulate the retry time having arrived.
    retried.next_retry_at = datetime.now(UTC) - timedelta(seconds=1)
    await db_session.flush()

    second_claim = await claim_next_url(db_session, job.id)

    assert second_claim is not None
    assert second_claim.id == claimed.id
    assert second_claim.attempts == 2


@pytest.mark.asyncio
async def test_retry_stops_after_max_attempts(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://max-retry-test.example.com",
    )

    # Attempt 1
    claimed = await claim_next_url(db_session, job.id)
    assert claimed is not None
    assert claimed.lease_token is not None

    await schedule_retry(db_session, claimed.id, claimed.lease_token, "First failure")

    # Attempt 2
    claimed.next_retry_at = datetime.now(UTC) - timedelta(seconds=1)
    await db_session.flush()

    claimed = await claim_next_url(db_session, job.id)
    assert claimed is not None
    assert claimed.lease_token is not None
    assert claimed.attempts == 2

    await schedule_retry(db_session, claimed.id, claimed.lease_token, "Second failure")

    # Attempt 3
    claimed.next_retry_at = datetime.now(UTC) - timedelta(seconds=1)
    await db_session.flush()

    claimed = await claim_next_url(db_session, job.id)
    assert claimed is not None
    assert claimed.lease_token is not None
    assert claimed.attempts == 3

    failed = await schedule_retry(
        db_session,
        claimed.id,
        claimed.lease_token,
        "Third failure",
    )

    assert failed.status == "failed"
    assert failed.next_retry_at is None
    assert failed.last_error == "Third failure"
    assert failed.lease_token is None
    assert failed.lease_expires_at is None

    assert await claim_next_url(db_session, job.id) is None


@pytest.mark.asyncio
async def test_mark_url_skipped(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://robots-skipped-test.example.com",
    )

    claimed = await claim_next_url(db_session, job.id)

    assert claimed is not None
    assert claimed.lease_token is not None

    skipped = await mark_url_skipped(
        db_session,
        claimed.id,
        claimed.lease_token,
        "Disallowed by robots.txt",
    )

    assert skipped.status == "skipped"
    assert skipped.last_error == "Disallowed by robots.txt"
    assert skipped.lease_token is None
    assert skipped.lease_expires_at is None
    assert skipped.next_retry_at is None

    # A skipped URL must not be claimed again.
    assert await claim_next_url(db_session, job.id) is None


@pytest.mark.asyncio
async def test_wrong_lease_token_cannot_skip_url(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://wrong-skip-lease-test.example.com",
    )

    claimed = await claim_next_url(db_session, job.id)

    assert claimed is not None
    assert claimed.lease_token is not None

    with pytest.raises(LeaseLostError, match="Worker does not own"):
        await mark_url_skipped(
            db_session,
            claimed.id,
            uuid.uuid4(),
            "Disallowed by robots.txt",
        )

    assert claimed.status == "running"


@pytest.mark.asyncio
async def test_mark_url_skipped_rejects_empty_reason(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://empty-skip-reason-test.example.com",
    )

    claimed = await claim_next_url(db_session, job.id)

    assert claimed is not None
    assert claimed.lease_token is not None

    with pytest.raises(ValueError, match="Skip reason cannot be empty"):
        await mark_url_skipped(
            db_session,
            claimed.id,
            claimed.lease_token,
            "   ",
        )

    assert claimed.status == "running"


@pytest.mark.asyncio
async def test_renew_url_lease_extends_valid_lease(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://renew-lease-test.example.com",
    )

    claimed = await claim_next_url(db_session, job.id)

    assert claimed is not None
    assert claimed.lease_token is not None
    assert claimed.lease_expires_at is not None

    original_expiry = claimed.lease_expires_at

    renewed = await renew_url_lease(
        db_session,
        claimed.id,
        claimed.lease_token,
    )

    assert renewed is True
    await db_session.refresh(claimed)

    assert claimed.lease_expires_at > original_expiry


@pytest.mark.asyncio
async def test_renew_url_lease_rejects_wrong_token(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://wrong-renew-token.example.com",
    )

    claimed = await claim_next_url(db_session, job.id)

    assert claimed is not None
    assert claimed.lease_token is not None

    renewed = await renew_url_lease(
        db_session,
        claimed.id,
        uuid.uuid4(),
    )

    assert renewed is False


@pytest.mark.asyncio
async def test_renew_url_lease_rejects_expired_lease(
    db_session: AsyncSession,
) -> None:
    job = await create_crawl_job_with_seed(
        db_session,
        "https://expired-renew-lease.example.com",
    )

    claimed = await claim_next_url(db_session, job.id)

    assert claimed is not None
    assert claimed.lease_token is not None

    claimed.lease_expires_at = datetime.now(UTC) - timedelta(seconds=1)
    await db_session.flush()

    renewed = await renew_url_lease(
        db_session,
        claimed.id,
        claimed.lease_token,
    )

    assert renewed is False
