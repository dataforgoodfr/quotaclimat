"""Add advertising.occurrence_transcript

What Mediatree's speech-to-text heard during each broadcast of an ad, read from the Mediatree transcripts of the
mediatree bucket, by s04_consolidation/e03_split_ad_occs_by_transcript. One row per broadcast (channel, start,
duration of its ad), so that an occurrence moved to another ad (new id) finds its text again.

Revision ID: e5b7d9f1a3c6
Revises: e5b1d3f7a9c2
Create Date: 2026-12-08

"""

from typing import Sequence, Union

import sqlalchemy as sa

from alembic import op

revision: str = "e5b7d9f1a3c6"
down_revision: Union[str, None] = "e5b1d3f7a9c2"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "occurrence_transcript",
        sa.Column("channel_name", sa.String(), nullable=False),
        sa.Column("occurrence_date", sa.DateTime(), nullable=False),
        sa.Column("duration_ms", sa.Integer(), nullable=False),
        sa.Column("transcript", sa.Text(), nullable=True),
        sa.Column("nb_words", sa.Integer(), nullable=False),
        sa.Column("margin_ms", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(), server_default=sa.text("now()"), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(), server_default=sa.text("now()"), nullable=False
        ),
        sa.PrimaryKeyConstraint("channel_name", "occurrence_date", "duration_ms"),
        schema="advertising",
    )


def downgrade() -> None:
    op.drop_table("occurrence_transcript", schema="advertising")
