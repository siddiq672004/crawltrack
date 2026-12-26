"""allow skipped crawl URLs

Revision ID: 2158f226a29a
Revises: b53467009a0b
"""

from collections.abc import Sequence

from alembic import op

revision: str = "2158f226a29a"
down_revision: str | Sequence[str] | None = "b53467009a0b"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Allow skipped as a crawl URL status."""

    op.drop_constraint(
        "ck_crawl_job_urls_status",
        "crawl_job_urls",
        type_="check",
    )

    op.create_check_constraint(
        "ck_crawl_job_urls_status",
        "crawl_job_urls",
        "status IN ('pending', 'running', 'completed', 'failed', 'skipped')",
    )


def downgrade() -> None:
    """Remove skipped from the allowed crawl URL statuses."""

    op.drop_constraint(
        "ck_crawl_job_urls_status",
        "crawl_job_urls",
        type_="check",
    )

    op.create_check_constraint(
        "ck_crawl_job_urls_status",
        "crawl_job_urls",
        "status IN ('pending', 'running', 'completed', 'failed')",
    )
