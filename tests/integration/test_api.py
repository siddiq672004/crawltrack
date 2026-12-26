from uuid import UUID

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import delete

import crawltrack.api.app as api_module
from crawltrack.api.app import app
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


def test_start_nonexistent_crawl_job_returns_404() -> None:
    response = client.post("/jobs/00000000-0000-0000-0000-000000000000/run")

    assert response.status_code == 404
