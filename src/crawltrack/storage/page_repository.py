import hashlib
import uuid
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from crawltrack.storage.models import URL, Page, PageSnapshot


async def save_page(
    session: AsyncSession,
    url_id: uuid.UUID,
    title: str | None,
    status_code: int,
    content: str,
) -> tuple[Page, bool]:
    """Save the latest page data and create a snapshot if content changed."""

    content_hash = hashlib.sha256(content.encode("utf-8")).hexdigest()

    # Lock the URL row to prevent simultaneous updates to the same page.
    url_result = await session.execute(select(URL).where(URL.id == url_id).with_for_update())
    url = url_result.scalar_one_or_none()

    if url is None:
        raise ValueError("URL does not exist")

    # Find the existing page record.
    page_result = await session.execute(select(Page).where(Page.url_id == url_id))
    page = page_result.scalar_one_or_none()

    content_changed = page is None or page.content_hash != content_hash

    if page is None:
        page = Page(url_id=url_id)
        session.add(page)
        await session.flush()

    # Update the latest page information.
    page.title = title
    page.content_hash = content_hash
    page.status_code = status_code
    page.fetched_at = datetime.now(UTC)

    # Keep a snapshot only for new or changed content.
    if content_changed:
        snapshot = PageSnapshot(
            page_id=page.id,
            content_hash=content_hash,
            content=content,
        )
        session.add(snapshot)

    await session.flush()

    return page, content_changed
