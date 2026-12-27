import asyncio
import logging
import uuid
from dataclasses import dataclass
from urllib.parse import urljoin

import httpx

from crawltrack.core.job_service import refresh_crawl_job_status
from crawltrack.core.url_utils import is_same_origin, normalize_url
from crawltrack.crawler.http_client import (
    FetchResult,
    HTTPFetcher,
    ResponseTooLargeError,
)
from crawltrack.crawler.robots import RobotsChecker, RobotsFetchError
from crawltrack.crawler.safe_transport import UnsafeAddressError
from crawltrack.parsers.html_parser import ParsedPage, parse_html
from crawltrack.queue.repository import (
    LeaseLostError,
    claim_next_url,
    get_owned_running_url,
    mark_url_completed,
    mark_url_failed,
    mark_url_skipped,
    renew_url_lease,
    schedule_retry,
)
from crawltrack.storage.database import AsyncSessionFactory
from crawltrack.storage.models import URL, CrawlJob
from crawltrack.storage.page_repository import save_page
from crawltrack.storage.repositories import add_url_to_job, register_url

logger = logging.getLogger(__name__)


class _JobPaused(Exception):
    """Signal that a URL claim must be rolled back because the job is paused."""


@dataclass(frozen=True, slots=True)
class ClaimedURL:
    """Information needed to process a claimed URL."""

    job_url_id: uuid.UUID
    url_id: uuid.UUID
    url: str
    lease_token: uuid.UUID
    seed_url: str


async def claim_url(job_id: uuid.UUID) -> ClaimedURL | None:
    """Claim a URL only when its crawl job is not paused."""

    async with AsyncSessionFactory() as session, session.begin():
        try:
            async with session.begin_nested():
                job_url = await claim_next_url(session, job_id)

                if job_url is None:
                    job = await session.get(CrawlJob, job_id)

                    if job is not None and job.status == "running":
                        await refresh_crawl_job_status(session, job_id)

                    return None

                if job_url.lease_token is None:
                    raise ValueError("Claimed URL has no lease token")

                url_record = await session.get(URL, job_url.url_id)

                if url_record is None:
                    raise ValueError("URL record not found")

                job = await session.get(CrawlJob, job_id)

                if job is None:
                    raise ValueError("Crawl job not found")

                job_status = await refresh_crawl_job_status(session, job_id)

                if job_status == "paused":
                    raise _JobPaused

                claimed_url = ClaimedURL(
                    job_url_id=job_url.id,
                    url_id=url_record.id,
                    url=url_record.normalized_url,
                    lease_token=job_url.lease_token,
                    seed_url=job.seed_url,
                )

        except _JobPaused:
            return None

    return claimed_url


async def fetch_claimed_url(
    fetcher: HTTPFetcher,
    url: str,
) -> FetchResult:
    """Fetch a webpage and return its HTTP response data."""

    return await fetcher.fetch(url)


REDIRECT_STATUSES = {301, 302, 303, 307, 308}
MAX_REDIRECTS = 10
LEASE_RENEW_INTERVAL_SECONDS = 40


class RobotsDisallowedRedirect(RuntimeError):
    """Raised when a redirect destination is disallowed by robots.txt."""


class OutOfScopeRedirect(RuntimeError):
    """Raised when a redirect destination is outside the crawl scope."""


async def fetch_with_robots_redirects(
    fetcher: HTTPFetcher,
    checker: RobotsChecker,
    url: str,
    *,
    seed_url: str,
) -> FetchResult:
    """Follow redirects only after checking each destination's robots policy."""

    current_url = url

    for redirect_count in range(MAX_REDIRECTS + 1):
        response = await fetcher.fetch_once(current_url)

        if response.status_code not in REDIRECT_STATUSES:
            response.raise_for_status()

            return FetchResult(
                url=url,
                final_url=str(response.url),
                status_code=response.status_code,
                headers=response.headers,
                content=response.content,
            )

        if redirect_count == MAX_REDIRECTS:
            raise httpx.TooManyRedirects(
                "Maximum redirect count exceeded",
                request=response.request,
            )

        location = response.headers.get("location")

        if not location:
            raise ValueError("Redirect response is missing its Location header")

        destination = normalize_url(urljoin(current_url, location))

        if not is_same_origin(destination, seed_url):
            raise OutOfScopeRedirect(f"Redirect destination outside crawl scope: {destination}")

        if not await checker.is_allowed(destination):
            raise RobotsDisallowedRedirect(
                f"Redirect destination disallowed by robots.txt: {destination}"
            )

        current_url = destination

    raise RuntimeError("Unexpected redirect handling state")


def parse_fetched_page(result: FetchResult) -> ParsedPage:
    """Decode fetched HTML and extract its metadata and links."""

    html = result.content.decode("utf-8", errors="replace")

    return parse_html(
        html=html,
        base_url=result.final_url,
    )


async def persist_page_and_complete(
    job_id: uuid.UUID,
    claimed: ClaimedURL,
    result: FetchResult,
    parsed_page: ParsedPage,
) -> bool:
    content = result.content.decode("utf-8", errors="replace")

    async with AsyncSessionFactory() as session, session.begin():
        await get_owned_running_url(
            session,
            claimed.job_url_id,
            claimed.lease_token,
        )

        _, content_changed = await save_page(
            session=session,
            url_id=claimed.url_id,
            title=parsed_page.title,
            status_code=result.status_code,
            content=content,
        )

        job = await session.get(CrawlJob, job_id)

        if job is None:
            raise ValueError("Crawl job not found")

        for link in parsed_page.links:
            try:
                if not is_same_origin(link, job.seed_url):
                    continue

                url = await register_url(session, link)
            except ValueError:
                continue

            await add_url_to_job(session, job_id, url.id)

        await mark_url_completed(
            session,
            claimed.job_url_id,
            claimed.lease_token,
        )
        await refresh_crawl_job_status(session, job_id)
    return content_changed


async def handle_fetch_failure(
    job_id: uuid.UUID,
    job_url_id: uuid.UUID,
    lease_token: uuid.UUID,
    error: Exception,
) -> None:
    retryable = is_retryable_error(error)
    logger.warning(
        "URL fetch failed: job_id=%s job_url_id=%s retryable=%s error=%s",
        job_id,
        job_url_id,
        retryable,
        error,
    )

    async with AsyncSessionFactory() as session, session.begin():
        if retryable:
            await schedule_retry(
                session,
                job_url_id,
                lease_token,
                str(error),
            )
        else:
            await mark_url_failed(
                session,
                job_url_id,
                lease_token,
                str(error),
            )
        await refresh_crawl_job_status(
            session,
            job_id,
        )


def is_retryable_error(error: Exception) -> bool:
    """Determine whether an HTTP fetching error should be retried."""

    if isinstance(error, httpx.HTTPStatusError):
        status_code = error.response.status_code
        return status_code == 429 or status_code >= 500

    return isinstance(error, httpx.RequestError)


async def handle_processing_failure(
    job_id: uuid.UUID,
    job_url_id: uuid.UUID,
    lease_token: uuid.UUID,
    error: Exception,
) -> None:
    error_message = str(error) or type(error).__name__
    logger.error(
        "URL processing failed permanently: job_id=%s job_url_id=%s error=%s",
        job_id,
        job_url_id,
        error_message,
    )

    async with AsyncSessionFactory() as session, session.begin():
        await mark_url_failed(
            session,
            job_url_id,
            lease_token,
            error_message,
        )

        await refresh_crawl_job_status(session, job_id)


async def maintain_url_lease(claimed: ClaimedURL) -> None:
    """Keep a claimed URL lease alive until processing finishes."""

    while True:
        await asyncio.sleep(LEASE_RENEW_INTERVAL_SECONDS)

        async with AsyncSessionFactory() as session, session.begin():
            renewed = await renew_url_lease(
                session,
                claimed.job_url_id,
                claimed.lease_token,
            )

        if not renewed:
            raise LeaseLostError("Worker lost ownership of URL lease")


async def process_claimed_url(
    job_id: uuid.UUID,
    fetcher: HTTPFetcher,
    claimed: ClaimedURL,
    robots_checker: RobotsChecker | None = None,
) -> bool:

    if not is_same_origin(claimed.url, claimed.seed_url):
        try:
            async with AsyncSessionFactory() as session, session.begin():
                await mark_url_skipped(
                    session,
                    claimed.job_url_id,
                    claimed.lease_token,
                    "URL outside crawl scope",
                )
                await refresh_crawl_job_status(session, job_id)
        except LeaseLostError:
            pass

        return False

    checker = robots_checker or RobotsChecker(fetcher)

    try:
        allowed = await checker.is_allowed(claimed.url)
    except UnsafeAddressError as error:
        try:
            await handle_processing_failure(
                job_id,
                claimed.job_url_id,
                claimed.lease_token,
                error,
            )
        except LeaseLostError:
            return False

        return False
    except ResponseTooLargeError as error:
        try:
            await handle_processing_failure(
                job_id,
                claimed.job_url_id,
                claimed.lease_token,
                error,
            )
        except LeaseLostError:
            return False

        return False

    except RobotsFetchError as error:
        try:
            async with AsyncSessionFactory() as session, session.begin():
                await schedule_retry(
                    session,
                    claimed.job_url_id,
                    claimed.lease_token,
                    str(error),
                )
                await refresh_crawl_job_status(session, job_id)
        except LeaseLostError:
            return False

        return False

    if not allowed:
        try:
            async with AsyncSessionFactory() as session, session.begin():
                await mark_url_skipped(
                    session,
                    claimed.job_url_id,
                    claimed.lease_token,
                    "Disallowed by robots.txt",
                )
                await refresh_crawl_job_status(session, job_id)
        except LeaseLostError:
            return False

        return False

    try:
        result = await fetch_with_robots_redirects(
            fetcher,
            checker,
            claimed.url,
            seed_url=claimed.seed_url,
        )

    except RobotsFetchError as error:
        try:
            async with AsyncSessionFactory() as session, session.begin():
                await schedule_retry(
                    session,
                    claimed.job_url_id,
                    claimed.lease_token,
                    str(error),
                )
                await refresh_crawl_job_status(session, job_id)
        except LeaseLostError:
            return False

        return False
    except OutOfScopeRedirect as error:
        try:
            async with AsyncSessionFactory() as session, session.begin():
                await mark_url_skipped(
                    session,
                    claimed.job_url_id,
                    claimed.lease_token,
                    str(error),
                )
                await refresh_crawl_job_status(session, job_id)
        except LeaseLostError:
            pass

        return False
    except RobotsDisallowedRedirect:
        try:
            async with AsyncSessionFactory() as session, session.begin():
                await mark_url_skipped(
                    session,
                    claimed.job_url_id,
                    claimed.lease_token,
                    "Redirect destination disallowed by robots.txt",
                )
                await refresh_crawl_job_status(session, job_id)
        except LeaseLostError:
            return False

        return False

    except (httpx.RequestError, httpx.HTTPStatusError) as error:
        try:
            await handle_fetch_failure(
                job_id,
                claimed.job_url_id,
                claimed.lease_token,
                error,
            )
        except LeaseLostError:
            return False

        return False
    except ValueError as error:
        try:
            await handle_processing_failure(
                job_id,
                claimed.job_url_id,
                claimed.lease_token,
                error,
            )
        except LeaseLostError:
            return False

        return False
    try:
        parsed_page = parse_fetched_page(result)

        content_changed = await persist_page_and_complete(
            job_id,
            claimed,
            result,
            parsed_page,
        )
    except LeaseLostError:
        return False
    except Exception as error:  # noqa: BLE001
        try:
            await handle_processing_failure(
                job_id,
                claimed.job_url_id,
                claimed.lease_token,
                error,
            )
        except LeaseLostError:
            return False

        return False

    logger.info(
        "URL processed successfully: job_id=%s url=%s content_changed=%s",
        job_id,
        claimed.url,
        content_changed,
    )
    return True


async def process_next_url(
    job_id: uuid.UUID,
    fetcher: HTTPFetcher,
    robots_checker: RobotsChecker | None = None,
) -> bool | None:
    """Claim a URL and process it while maintaining its lease."""

    claimed = await claim_url(job_id)

    if claimed is None:
        return None
    logger.info(
        "Claimed URL for processing: job_id=%s url=%s",
        job_id,
        claimed.url,
    )

    processing_task = asyncio.create_task(
        process_claimed_url(
            job_id,
            fetcher,
            claimed,
            robots_checker,
        )
    )

    heartbeat_task = asyncio.create_task(maintain_url_lease(claimed))

    try:
        done, _ = await asyncio.wait(
            {processing_task, heartbeat_task},
            return_when=asyncio.FIRST_COMPLETED,
        )

        if processing_task in done:
            return processing_task.result()

        heartbeat_task.result()

        raise RuntimeError("URL lease heartbeat stopped unexpectedly")

    except LeaseLostError:
        logger.warning(
            "Worker lost URL lease: job_id=%s job_url_id=%s url=%s",
            job_id,
            claimed.job_url_id,
            claimed.url,
        )
        return False

    finally:
        for task in (processing_task, heartbeat_task):
            if not task.done():
                task.cancel()

        await asyncio.gather(
            processing_task,
            heartbeat_task,
            return_exceptions=True,
        )
