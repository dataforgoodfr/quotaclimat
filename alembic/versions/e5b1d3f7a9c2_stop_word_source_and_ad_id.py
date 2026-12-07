"""Add source and ad_id to stop_word

Stop word candidates are also generated from the ads detected by the advertising pipeline
(quotaclimat/data_processing/mediatree/stop_word/ad_stop_words.py): source 'ad_detection' and the ad they come from,
saved with validated = false for a human review. NULL source: the repeated contexts of the top keywords (the
historical method).

Revision ID: e5b1d3f7a9c2
Revises: c4e8a2d6f0b1
Create Date: 2026-12-07

"""

from typing import Sequence, Union

import sqlalchemy as sa

from alembic import op

revision: str = "e5b1d3f7a9c2"
down_revision: Union[str, None] = "c4e8a2d6f0b1"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column("stop_word", sa.Column("source", sa.Text(), nullable=True))
    op.add_column("stop_word", sa.Column("ad_id", sa.Text(), nullable=True))


def downgrade() -> None:
    op.drop_column("stop_word", "ad_id")
    op.drop_column("stop_word", "source")
