from uuid import UUID

from fastapi import BackgroundTasks, FastAPI, HTTPException, status
from sqlalchemy import select

from crawltrack.api.schemas import (
    CrawlJobCreate,
    CrawlJobResponse,
    CrawlJobURLResponse,
)
from crawltrack.core.job_service import create_crawl_job_with_seed
from crawltrack.crawler.http_client import HTTPFetcher
from crawltrack.crawler.robots import RobotsChecker
from crawltrack.crawler.worker import run_workers
from crawltrack.storage.database import AsyncSessionFactory
from crawltrack.storage.models import URL, CrawlJob, CrawlJobURL

app = FastAPI(
    title="CrawlTrack API",
    description="An asynchronous web crawling and change-detection engine.",
    version="0.1.0",
)


async def execute_crawl_job(
    job_id: UUID,
    worker_count: int = 3,
) -> int:
    """Execute a crawl job using a shared fetcher and robots checker."""

    async with HTTPFetcher() as fetcher:
        robots_checker = RobotsChecker(fetcher)

        return await run_workers(
            job_id=job_id,
            worker_count=worker_count,
            fetcher=fetcher,
            robots_checker=robots_checker,
        )


@app.get("/health")
async def health_check() -> dict[str, str]:
    return {"status": "healthy"}


@app.post(
    "/jobs",
    response_model=CrawlJobResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_job(payload: CrawlJobCreate) -> CrawlJobResponse:
    try:
        async with AsyncSessionFactory() as session, session.begin():
            job = await create_crawl_job_with_seed(
                session,
                str(payload.seed_url),
            )
            await session.flush()

            return CrawlJobResponse.model_validate(job)
    except ValueError as error:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=str(error),
        ) from error


@app.get("/jobs/{job_id}", response_model=CrawlJobResponse)
async def get_job(job_id: UUID) -> CrawlJobResponse:
    async with AsyncSessionFactory() as session:
        job = await session.get(CrawlJob, job_id)

        if job is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Crawl job not found",
            )

        return CrawlJobResponse.model_validate(job)


@app.post(
    "/jobs/{job_id}/run",
    response_model=CrawlJobResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def start_crawl_job(
    job_id: UUID,
    background_tasks: BackgroundTasks,
) -> CrawlJobResponse:
    async with AsyncSessionFactory() as session, session.begin():
        result = await session.execute(
            select(CrawlJob).where(CrawlJob.id == job_id).with_for_update(key_share=True)
        )
        job = result.scalar_one_or_none()

        if job is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Crawl job not found",
            )

        if job.status != "pending":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Crawl job has already been started",
            )

        job.status = "running"
        await session.flush()

        response = CrawlJobResponse.model_validate(job)

    background_tasks.add_task(execute_crawl_job, job_id)

    return response


@app.get(
    "/jobs/{job_id}/urls",
    response_model=list[CrawlJobURLResponse],
)
async def list_job_urls(job_id: UUID) -> list[CrawlJobURLResponse]:
    async with AsyncSessionFactory() as session:
        job = await session.get(CrawlJob, job_id)

        if job is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Crawl job not found",
            )

        result = await session.execute(
            select(CrawlJobURL, URL.normalized_url)
            .join(URL, CrawlJobURL.url_id == URL.id)
            .where(CrawlJobURL.crawl_job_id == job_id)
            .order_by(CrawlJobURL.id)
        )

        rows = result.all()

        return [
            CrawlJobURLResponse(
                id=queue_entry.id,
                url=url,
                status=queue_entry.status,
                attempts=queue_entry.attempts,
                last_error=queue_entry.last_error,
            )
            for queue_entry, url in rows
        ]
