from uuid import UUID

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import delete

import crawltrack.api.app as api_module
from crawltrack.api.app import app
from crawltrack.core.job_service import create_crawl_job_with_seed
from crawltrack.storage.database import AsyncSessionFactory
from crawltrack.storage.models import URL, CrawlJob, CrawlJobURL

client = TestClient(app)


@pytest.mark.asyncio
async def test_create_and_retrieve_crawl_job() -> None:
    response = client.post(
        "/jobs",
        json={"seed_url": "https://api-test.example/"},
    )

    assert response.status_code == 201
    created_job = response.json()

    assert created_job["seed_url"] == "https://api-test.example/"
    assert created_job["status"] == "pending"

    job_id = created_job["id"]

    try:
        get_response = client.get(f"/jobs/{job_id}")

        assert get_response.status_code == 200
        assert get_response.json()["id"] == job_id

        urls_response = client.get(f"/jobs/{job_id}/urls")

        assert urls_response.status_code == 200
        urls = urls_response.json()

        assert len(urls) == 1
        assert urls[0]["url"] == "https://api-test.example/"
        assert urls[0]["status"] == "pending"
    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(
                delete(URL).where(URL.normalized_url == "https://api-test.example/")
            )


def test_get_nonexistent_job_returns_404() -> None:
    response = client.get("/jobs/00000000-0000-0000-0000-000000000000")

    assert response.status_code == 404


def test_create_job_rejects_invalid_url() -> None:
    response = client.post(
        "/jobs",
        json={"seed_url": "not-a-valid-url"},
    )

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_start_crawl_job_schedules_background_execution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    executed_jobs: list[UUID] = []

    async def fake_execute_crawl_job(job_id: UUID) -> int:
        executed_jobs.append(job_id)
        return 0

    monkeypatch.setattr(
        api_module,
        "execute_crawl_job",
        fake_execute_crawl_job,
    )

    create_response = client.post(
        "/jobs",
        json={"seed_url": "https://api-run-test.example/"},
    )

    assert create_response.status_code == 201
    job_id = create_response.json()["id"]

    try:
        run_response = client.post(f"/jobs/{job_id}/run")

        assert run_response.status_code == 202
        assert run_response.json()["status"] == "running"
        assert executed_jobs == [UUID(job_id)]

        duplicate_response = client.post(f"/jobs/{job_id}/run")

        assert duplicate_response.status_code == 409
        assert executed_jobs == [UUID(job_id)]
    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(
                delete(URL).where(URL.normalized_url == "https://api-run-test.example/")
            )


@pytest.mark.asyncio
async def test_pause_running_crawl_job() -> None:
    seed_url = "https://api-pause-test.example/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job.status = "running"
        job_id = job.id

    try:
        response = client.post(f"/jobs/{job_id}/pause")

        assert response.status_code == 200
        assert response.json()["status"] == "paused"

        async with AsyncSessionFactory() as session:
            job = await session.get(CrawlJob, job_id)

            assert job is not None
            assert job.status == "paused"
    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_resume_paused_crawl_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seed_url = "https://api-resume-test.example/"
    executed_jobs: list[UUID] = []

    async def fake_execute_crawl_job(job_id: UUID) -> int:
        executed_jobs.append(job_id)
        return 0

    monkeypatch.setattr(
        api_module,
        "execute_crawl_job",
        fake_execute_crawl_job,
    )

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job.status = "paused"
        job_id = job.id

    try:
        response = client.post(f"/jobs/{job_id}/resume")

        assert response.status_code == 202
        assert response.json()["status"] == "running"
        assert executed_jobs == [job_id]
        assert job_id not in api_module._active_crawl_jobs

        duplicate_response = client.post(f"/jobs/{job_id}/resume")
        assert duplicate_response.status_code == 409

    finally:
        api_module._active_crawl_jobs.discard(job_id)

        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
@pytest.mark.parametrize("initial_status", ["pending", "paused", "completed"])
async def test_pause_rejects_non_running_job(initial_status: str) -> None:
    seed_url = f"https://api-pause-{initial_status}.example/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job.status = initial_status
        job_id = job.id

    try:
        response = client.post(f"/jobs/{job_id}/pause")

        assert response.status_code == 409
        assert response.json()["detail"] == ("Only running crawl jobs can be paused")

        async with AsyncSessionFactory() as session:
            job = await session.get(CrawlJob, job_id)

            assert job is not None
            assert job.status == initial_status

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
@pytest.mark.parametrize("initial_status", ["pending", "running", "completed"])
async def test_resume_rejects_non_paused_job(initial_status: str) -> None:
    seed_url = f"https://api-resume-{initial_status}.example/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job.status = initial_status
        job_id = job.id

    try:
        response = client.post(f"/jobs/{job_id}/resume")

        assert response.status_code == 409
        assert response.json()["detail"] == ("Only paused crawl jobs can be resumed")

        async with AsyncSessionFactory() as session:
            job = await session.get(CrawlJob, job_id)

            assert job is not None
            assert job.status == initial_status

    finally:
        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


@pytest.mark.asyncio
async def test_resume_rejects_job_with_active_workers() -> None:
    seed_url = "https://api-resume-active-test.example/"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)
        job.status = "paused"
        job_id = job.id

    api_module._active_crawl_jobs.add(job_id)

    try:
        response = client.post(f"/jobs/{job_id}/resume")

        assert response.status_code == 409
        assert response.json()["detail"] == ("Crawl job workers are still shutting down")

        async with AsyncSessionFactory() as session:
            job = await session.get(CrawlJob, job_id)

            assert job is not None
            assert job.status == "paused"

    finally:
        api_module._active_crawl_jobs.discard(job_id)

        async with AsyncSessionFactory() as session, session.begin():
            await session.execute(delete(CrawlJobURL).where(CrawlJobURL.crawl_job_id == job_id))
            await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))
            await session.execute(delete(URL).where(URL.normalized_url == seed_url))


def test_start_nonexistent_crawl_job_returns_404() -> None:
    response = client.post("/jobs/00000000-0000-0000-0000-000000000000/run")

    assert response.status_code == 404


def test_create_job_rejects_url_with_credentials() -> None:
    response = client.post(
        "/jobs",
        json={"seed_url": "https://user:password@example.com/"},
    )

    assert response.status_code == 422
