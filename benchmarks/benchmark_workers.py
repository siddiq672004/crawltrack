import argparse
import asyncio
import math
import statistics
import time
import uuid
from collections.abc import Callable

import httpx
from sqlalchemy import delete, func, select

from crawltrack.core.job_service import create_crawl_job_with_seed
from crawltrack.crawler import worker as worker_service
from crawltrack.crawler.http_client import HTTPFetcher
from crawltrack.crawler.rate_limiter import DomainRateLimiter
from crawltrack.crawler.robots import RobotsChecker
from crawltrack.storage.database import AsyncSessionFactory
from crawltrack.storage.models import URL, CrawlJob, CrawlJobURL
from crawltrack.storage.repositories import add_url_to_job, register_url

DEFAULT_URL_COUNT = 100
DEFAULT_WORKER_COUNTS = [1, 2, 3, 5]

SYNTHETIC_HTML = """
<html>
    <head>
        <title>CrawlTrack Benchmark Page</title>
        <meta name="description" content="Synthetic benchmark page">
    </head>
    <body>
        <h1>Benchmark</h1>
        <h2>Performance Testing</h2>
        <p>This page is used to measure crawler performance.</p>
    </body>
</html>
"""


def create_mock_handler() -> Callable[[httpx.Request], httpx.Response]:
    """Return a handler that serves robots.txt and synthetic HTML pages."""

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(
                200,
                request=request,
                text="User-agent: *\nAllow: /",
            )

        return httpx.Response(
            200,
            request=request,
            headers={"Content-Type": "text/html; charset=utf-8"},
            text=SYNTHETIC_HTML,
        )

    return handler


async def prepare_benchmark_job(
    url_count: int,
    hostname: str,
) -> uuid.UUID:
    """Create a crawl job containing a fixed number of URLs."""

    if url_count <= 0:
        raise ValueError("URL count must be positive")

    seed_url = f"https://{hostname}/page-0"

    async with AsyncSessionFactory() as session, session.begin():
        job = await create_crawl_job_with_seed(session, seed_url)

        for index in range(1, url_count):
            url = await register_url(
                session,
                f"https://{hostname}/page-{index}",
            )
            await add_url_to_job(session, job.id, url.id)

        return job.id


async def cleanup_benchmark_job(
    job_id: uuid.UUID,
    hostname: str,
) -> None:
    """Remove benchmark job data after a run."""

    async with AsyncSessionFactory() as session, session.begin():
        await session.execute(delete(CrawlJob).where(CrawlJob.id == job_id))

        await session.execute(delete(URL).where(URL.domain == hostname))


async def measure_worker_latency(
    job_id: uuid.UUID,
    worker_count: int,
    fetcher: HTTPFetcher,
    robots_checker: RobotsChecker,
) -> list[float]:
    """Run workers and record the time spent processing each URL."""

    latencies: list[float] = []
    original_process_next_url = worker_service.process_next_url

    async def timed_process_next_url(*args, **kwargs):
        start = time.perf_counter()

        result = await original_process_next_url(*args, **kwargs)

        elapsed = time.perf_counter() - start

        if result:
            latencies.append(elapsed)

        return result

    worker_service.process_next_url = timed_process_next_url

    try:
        await worker_service.run_workers(
            job_id,
            worker_count,
            fetcher,
            robots_checker,
        )
    finally:
        worker_service.process_next_url = original_process_next_url

    return latencies


async def count_completed_urls(job_id: uuid.UUID) -> int:
    """Return the number of URLs successfully completed by a crawl job."""

    async with AsyncSessionFactory() as session:
        result = await session.execute(
            select(func.count(CrawlJobURL.id)).where(
                CrawlJobURL.crawl_job_id == job_id,
                CrawlJobURL.status == "completed",
            )
        )

        return result.scalar_one()


async def run_benchmark(
    url_count: int,
    worker_count: int,
) -> dict[str, float]:
    """Run one benchmark using a real PostgreSQL queue and mock HTTP."""

    hostname = f"{uuid.uuid4().hex}.benchmark.example.com"
    job_id = await prepare_benchmark_job(url_count, hostname)

    try:
        async with HTTPFetcher(
            transport=httpx.MockTransport(create_mock_handler()),
            rate_limiter=DomainRateLimiter(min_interval=0),
        ) as fetcher:
            robots_checker = RobotsChecker(fetcher)

            start = time.perf_counter()

            latencies = await measure_worker_latency(
                job_id,
                worker_count,
                fetcher,
                robots_checker,
            )

            duration = time.perf_counter() - start

        completed = await count_completed_urls(job_id)

        if completed != url_count:
            raise RuntimeError(f"Expected {url_count} completed URLs, got {completed}")
        if len(latencies) != completed:
            raise RuntimeError(f"Expected {completed} latency samples, got {len(latencies)}")
        return {
            "workers": worker_count,
            "completed": completed,
            "duration": duration,
            "throughput": completed / duration,
            "average_latency": statistics.mean(latencies),
            "p50_latency": statistics.median(latencies),
            "p95_latency": sorted(latencies)[math.ceil(len(latencies) * 0.95) - 1],
        }
    finally:
        await cleanup_benchmark_job(job_id, hostname)


async def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark CrawlTrack worker throughput.")
    parser.add_argument(
        "--urls",
        type=int,
        default=DEFAULT_URL_COUNT,
        help="Number of URLs to crawl (default: 100).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        nargs="+",
        default=DEFAULT_WORKER_COUNTS,
        help="Worker counts to test (default: 1 2 3 5).",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=3,
        help="Number of repetitions per worker count (default: 3).",
    )

    args = parser.parse_args()
    if args.urls <= 0:
        parser.error("--urls must be greater than zero")

    if args.runs <= 0:
        parser.error("--runs must be greater than zero")

    if any(count <= 0 for count in args.workers):
        parser.error("Every worker count must be greater than zero")

    print(f"\nCrawlTrack benchmark: {args.urls} URLs")
    print("-" * 75)
    print(
        f"{'Workers':>8} {'Completed':>10} {'Seconds':>10} "
        f"{'URLs/sec':>10} {'Avg ms':>10} {'P50 ms':>10} {'P95 ms':>10}"
    )

    for worker_count in args.workers:
        results = []

        for run_number in range(1, args.runs + 1):
            print(f"\nRunning {worker_count} workers (run {run_number}/{args.runs})...")
            result = await run_benchmark(args.urls, worker_count)
            results.append(result)

        median_duration = statistics.median(result["duration"] for result in results)
        median_throughput = statistics.median(result["throughput"] for result in results)
        median_average = statistics.median(result["average_latency"] for result in results)
        median_p50 = statistics.median(result["p50_latency"] for result in results)
        median_p95 = statistics.median(result["p95_latency"] for result in results)

        print(
            f"{worker_count:>8} "
            f"{args.urls:>10} "
            f"{median_duration:>10.3f} "
            f"{median_throughput:>10.2f} "
            f"{median_average * 1000:>10.2f} "
            f"{median_p50 * 1000:>10.2f} "
            f"{median_p95 * 1000:>10.2f}"
        )


if __name__ == "__main__":
    asyncio.run(main())
