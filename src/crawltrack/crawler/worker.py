import asyncio
import logging
import uuid

from crawltrack.crawler.http_client import HTTPFetcher
from crawltrack.crawler.robots import RobotsChecker
from crawltrack.crawler.service import process_next_url
from crawltrack.storage.database import AsyncSessionFactory
from crawltrack.storage.models import CrawlJob

logger = logging.getLogger(__name__)


async def run_worker(
    job_id: uuid.UUID,
    fetcher: HTTPFetcher,
    robots_checker: RobotsChecker,
    idle_poll_interval: float = 1.0,
    stop_event: asyncio.Event | None = None,
) -> int:
    """Process URLs until the job finishes or graceful shutdown is requested."""

    if idle_poll_interval <= 0:
        raise ValueError("idle_poll_interval must be positive")

    processed_count = 0
    logger.info("Worker started for crawl job %s", job_id)
    while stop_event is None or not stop_event.is_set():
        result = await process_next_url(
            job_id,
            fetcher,
            robots_checker,
        )

        if result is not None:
            processed_count += 1
            continue

        async with AsyncSessionFactory() as session:
            job = await session.get(CrawlJob, job_id)

            if job is None:
                raise ValueError("Crawl job not found")

            if job.status in {"completed", "failed", "paused"}:
                logger.info(
                    "Worker stopped for crawl job %s: status=%s, processed=%s",
                    job_id,
                    job.status,
                    processed_count,
                )
                return processed_count

        if stop_event is None:
            await asyncio.sleep(idle_poll_interval)
        else:
            try:
                await asyncio.wait_for(
                    stop_event.wait(),
                    timeout=idle_poll_interval,
                )
            except TimeoutError:
                pass

    logger.info(
        "Worker stopped for crawl job %s: shutdown requested, processed=%s",
        job_id,
        processed_count,
    )
    return processed_count


async def run_workers(
    job_id: uuid.UUID,
    worker_count: int,
    fetcher: HTTPFetcher,
    robots_checker: RobotsChecker,
    idle_poll_interval: float = 1.0,
    stop_event: asyncio.Event | None = None,
) -> int:
    """Run multiple workers concurrently for one crawl job."""

    if worker_count <= 0:
        raise ValueError("worker_count must be positive")

    results: list[int] = []

    async def run_and_record() -> None:
        count = await run_worker(
            job_id,
            fetcher,
            robots_checker,
            idle_poll_interval,
            stop_event,
        )
        results.append(count)

    async with asyncio.TaskGroup() as task_group:
        for _ in range(worker_count):
            task_group.create_task(run_and_record())

    return sum(results)
