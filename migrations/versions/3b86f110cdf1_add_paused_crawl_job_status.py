"""add paused crawl job status

Revision ID: 3b86f110cdf1
Revises: 2158f226a29a
"""

from collections.abc import Sequence

from alembic import op

revision: str = "3b86f110cdf1"
down_revision: str | Sequence[str] | None = "2158f226a29a"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Allow paused as a crawl job status."""

    op.drop_constraint(
        "ck_crawl_jobs_status",
        "crawl_jobs",
        type_="check",
    )

    op.create_check_constraint(
        "ck_crawl_jobs_status",
        "crawl_jobs",
        "status IN ('pending', 'running', 'paused', 'completed', 'failed')",
    )


def downgrade() -> None:
    """Remove paused from the allowed crawl job statuses."""

    op.execute("UPDATE crawl_jobs SET status = 'pending' WHERE status = 'paused'")

    op.drop_constraint(
        "ck_crawl_jobs_status",
        "crawl_jobs",
        type_="check",
    )

    op.create_check_constraint(
        "ck_crawl_jobs_status",
        "crawl_jobs",
        "status IN ('pending', 'running', 'completed', 'failed')",
    )
