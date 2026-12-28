"""add crawl queue integrity constraints

Revision ID: fa4a073df6cf
Revises: 3b86f110cdf1
"""

from collections.abc import Sequence

from alembic import op

revision: str = "fa4a073df6cf"
down_revision: str | Sequence[str] | None = "3b86f110cdf1"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Enforce crawl queue data integrity."""

    op.create_check_constraint(
        "ck_crawl_job_urls_attempts_non_negative",
        "crawl_job_urls",
        "attempts >= 0",
    )

    op.create_check_constraint(
        "ck_crawl_job_urls_lease_fields_consistent",
        "crawl_job_urls",
        """
        (lease_token IS NULL AND lease_expires_at IS NULL)
        OR
        (lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)
        """,
    )


def downgrade() -> None:
    """Remove crawl queue integrity constraints."""

    op.drop_constraint(
        "ck_crawl_job_urls_lease_fields_consistent",
        "crawl_job_urls",
        type_="check",
    )

    op.drop_constraint(
        "ck_crawl_job_urls_attempts_non_negative",
        "crawl_job_urls",
        type_="check",
    )
