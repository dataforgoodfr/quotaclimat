"""Drop the transcript columns of ad_screenshot

The split of the mixed ads (s04_consolidation/e03_split_mixed_ads) no longer compares transcripts: the Mediatree
transcripts, cut on the time of a broadcast, split broadcasts of one spot. Only the mosaics decide.

Revision ID: c4e8a2d6f0b1
Revises: a7c3e9f1b5d2
Create Date: 2026-12-03

"""

from typing import Sequence, Union

import sqlalchemy as sa

from alembic import op

revision: str = "c4e8a2d6f0b1"
down_revision: Union[str, None] = "a7c3e9f1b5d2"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.drop_column("ad_screenshot", "transcript_details", schema="advertising")
    op.drop_column("ad_screenshot", "transcript", schema="advertising")


def downgrade() -> None:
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
