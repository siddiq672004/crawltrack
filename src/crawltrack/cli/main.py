import argparse
import asyncio
import logging
import signal
from uuid import UUID

from sqlalchemy import select

from crawltrack.core.job_service import create_crawl_job_with_seed
from crawltrack.crawler.http_client import HTTPFetcher
from crawltrack.crawler.robots import RobotsChecker
from crawltrack.crawler.worker import run_workers
from crawltrack.storage.database import AsyncSessionFactory
from crawltrack.storage.models import URL, CrawlJob, CrawlJobURL
from crawltrack.storage.repositories import get_crawl_job


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line argument parser."""

    parser = argparse.ArgumentParser(
        prog="crawltrack",
        description="An asynchronous web crawling and change-detection engine.",
    )

    subparsers = parser.add_subparsers(
        dest="command",
        required=True,
    )

    create_parser = subparsers.add_parser(
        "create",
        help="Create a new crawl job.",
    )
    create_parser.add_argument(
        "url",
        help="Seed URL to start crawling from.",
    )

    run_parser = subparsers.add_parser(
        "run",
        help="Start a crawl job.",
    )
    run_parser.add_argument(
        "job_id",
        type=UUID,
        help="UUID of the crawl job.",
    )

    status_parser = subparsers.add_parser(
        "status",
        help="Display crawl job status.",
    )
    status_parser.add_argument(
        "job_id",
        type=UUID,
        help="UUID of the crawl job.",
    )

    urls_parser = subparsers.add_parser(
        "urls",
        help="List URLs associated with a crawl job.",
    )
    urls_parser.add_argument(
        "job_id",
        type=UUID,
        help="UUID of the crawl job.",
    )

    return parser


async def create_job(url: str) -> None:
    """Create a crawl job and display its ID."""

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, url)

    print("Crawl job created successfully.")
    print(f"Job ID: {job.id}")
    print(f"Seed URL: {job.seed_url}")
    print(f"Status: {job.status}")


async def show_job_status(job_id: UUID) -> None:
    """Retrieve and display crawl job details."""

    async with AsyncSessionFactory() as session:
        job = await get_crawl_job(session, job_id)

        if job is None:
            raise SystemExit("Error: Crawl job not found.")

        print(f"Job ID: {job.id}")
        print(f"Seed URL: {job.seed_url}")
        print(f"Status: {job.status}")
        print(f"Created At: {job.created_at}")


async def show_job_urls(job_id: UUID) -> None:
    """Display URLs associated with a crawl job."""

    async with AsyncSessionFactory() as session:
        job = await get_crawl_job(session, job_id)

        if job is None:
            raise SystemExit("Error: Crawl job not found.")

        result = await session.execute(
            select(CrawlJobURL, URL.normalized_url)
            .join(URL, CrawlJobURL.url_id == URL.id)
            .where(CrawlJobURL.crawl_job_id == job_id)
            .order_by(CrawlJobURL.id)
        )

        rows = result.all()

        if not rows:
            print("No URLs found for this crawl job.")
            return

        for queue_entry, url in rows:
            print(f"URL: {url}")
            print(f"Status: {queue_entry.status}")
            print(f"Attempts: {queue_entry.attempts}")
            print(f"Last Error: {queue_entry.last_error or 'None'}")
            print("-" * 50)


def install_shutdown_handlers(
    stop_event: asyncio.Event,
) -> tuple[asyncio.AbstractEventLoop, list[signal.Signals]]:
    """Register signals that request graceful worker shutdown."""

    loop = asyncio.get_running_loop()
    registered_signals: list[signal.Signals] = []

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except (NotImplementedError, RuntimeError):
            continue

        registered_signals.append(sig)

    return loop, registered_signals


async def run_crawl_job(job_id: UUID) -> None:
    """Execute a crawl job using the worker pool."""

    async with AsyncSessionFactory() as session, session.begin():
        result = await session.execute(
            select(CrawlJob).where(CrawlJob.id == job_id).with_for_update(key_share=True)
        )
        job = result.scalar_one_or_none()

        if job is None:
            raise SystemExit("Error: Crawl job not found.")

        if job.status not in {"pending", "paused"}:
            raise SystemExit(f"Error: Cannot start job with status '{job.status}'.")

        job.status = "running"

    stop_event = asyncio.Event()
    loop, registered_signals = install_shutdown_handlers(stop_event)

    try:
        async with HTTPFetcher() as fetcher:
            robots_checker = RobotsChecker(fetcher)

            processed_count = await run_workers(
                job_id=job_id,
                worker_count=3,
                fetcher=fetcher,
                robots_checker=robots_checker,
                stop_event=stop_event,
            )
    except asyncio.CancelledError as error:
        try:
            async with AsyncSessionFactory() as session, session.begin():
                result = await session.execute(
                    select(CrawlJob).where(CrawlJob.id == job_id).with_for_update()
                )
                job = result.scalar_one_or_none()

                if job is not None and job.status == "running":
                    job.status = "paused"
        except Exception as recovery_error:  # noqa: BLE001
            error.add_note(f"Could not pause crawl job after cancellation: {recovery_error!r}")
        raise
    except Exception as error:
        try:
            async with AsyncSessionFactory() as session, session.begin():
                result = await session.execute(
                    select(CrawlJob).where(CrawlJob.id == job_id).with_for_update()
                )
                job = result.scalar_one_or_none()

                if job is not None and job.status == "running":
                    job.status = "paused"
        except Exception as recovery_error:  # noqa: BLE001
            error.add_note(f"Could not pause crawl job after worker failure: {recovery_error!r}")
        raise
    finally:
        for sig in registered_signals:
            loop.remove_signal_handler(sig)

    if stop_event.is_set():
        async with AsyncSessionFactory() as session, session.begin():
            result = await session.execute(
                select(CrawlJob).where(CrawlJob.id == job_id).with_for_update()
            )
            job = result.scalar_one()

            if job.status == "running":
                job.status = "paused"

    print("Crawl execution finished.")
    print(f"Processed URLs: {processed_count}")


def main() -> None:
    """CLI entry point."""

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    parser = build_parser()
    args = parser.parse_args()

    if args.command == "create":
        asyncio.run(create_job(args.url))

    elif args.command == "status":
        asyncio.run(show_job_status(args.job_id))

    elif args.command == "run":
        asyncio.run(run_crawl_job(args.job_id))
    elif args.command == "urls":
        asyncio.run(show_job_urls(args.job_id))


if __name__ == "__main__":
    main()
