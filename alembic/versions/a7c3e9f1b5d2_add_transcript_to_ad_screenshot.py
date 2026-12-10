"""Add transcript columns to ad_screenshot

Revision ID: a7c3e9f1b5d2
Revises: b8d2f4a6c1e3
Create Date: 2026-12-03

"""

from typing import Sequence, Union

import sqlalchemy as sa

from alembic import op

revision: str = "a7c3e9f1b5d2"
down_revision: Union[str, None] = "b8d2f4a6c1e3"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "ad_screenshot",
        sa.Column("transcript", sa.Text(), nullable=True),
        schema="advertising",
    )
    op.add_column(
        "ad_screenshot",
        sa.Column("transcript_details", sa.JSON(), nullable=True),
        schema="advertising",
    )


def downgrade() -> None:
    op.drop_column("ad_screenshot", "transcript_details", schema="advertising")
    op.drop_column("ad_screenshot", "transcript", schema="advertising")
