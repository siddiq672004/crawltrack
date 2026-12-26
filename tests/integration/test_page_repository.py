import uuid
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from crawltrack.storage.database import engine
from crawltrack.storage.models import PageSnapshot
from crawltrack.storage.page_repository import save_page
from crawltrack.storage.repositories import register_url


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
async def test_save_new_page(
    db_session: AsyncSession,
) -> None:
    url = await register_url(
        db_session,
        "https://example.com",
    )

    page, changed = await save_page(
        db_session,
        url.id,
        "Example Domain",
        200,
        "<html><body>Hello</body></html>",
    )

    assert changed is True
    assert page.title == "Example Domain"
    assert page.status_code == 200
    assert page.content_hash is not None

    result = await db_session.execute(select(PageSnapshot).where(PageSnapshot.page_id == page.id))
    snapshots = result.scalars().all()

    assert len(snapshots) == 1


@pytest.mark.asyncio
async def test_unchanged_content_does_not_create_snapshot(
    db_session: AsyncSession,
) -> None:
    url = await register_url(
        db_session,
        "https://example.com/unchanged",
    )

    first_page, first_changed = await save_page(
        db_session,
        url.id,
        "Example",
        200,
        "<html>Hello</html>",
    )
    # first_hash = first_page.content_hash

    second_page, second_changed = await save_page(
        db_session,
        url.id,
        "Example Updated",
        200,
        "<html>Hello</html>",
    )

    assert first_changed is True
    assert second_changed is False
    assert first_page.id == second_page.id
    assert second_page.title == "Example Updated"

    result = await db_session.execute(
        select(PageSnapshot).where(PageSnapshot.page_id == second_page.id)
    )
    snapshots = result.scalars().all()

    assert len(snapshots) == 1


@pytest.mark.asyncio
async def test_changed_content_creates_new_snapshot(
    db_session: AsyncSession,
) -> None:
    url = await register_url(
        db_session,
        "https://example.com/changed",
    )

    first_page, first_changed = await save_page(
        db_session,
        url.id,
        "Example",
        200,
        "<html>Old content</html>",
    )
    first_hash = first_page.content_hash

    second_page, second_changed = await save_page(
        db_session,
        url.id,
        "Example",
        200,
        "<html>New content</html>",
    )

    assert first_changed is True
    assert second_changed is True
    assert first_page.id == second_page.id
    # assert first_page.content_hash != second_page.content_hash
    assert first_hash != second_page.content_hash

    result = await db_session.execute(
        select(PageSnapshot).where(PageSnapshot.page_id == second_page.id)
    )
    snapshots = result.scalars().all()

    assert len(snapshots) == 2
    assert {snapshot.content for snapshot in snapshots} == {
        "<html>Old content</html>",
        "<html>New content</html>",
    }


@pytest.mark.asyncio
async def test_save_page_rejects_unknown_url(
    db_session: AsyncSession,
) -> None:
    with pytest.raises(ValueError, match="URL does not exist"):
        await save_page(
            db_session,
            uuid.uuid4(),
            "Example",
            200,
            "<html>Hello</html>",
        )
