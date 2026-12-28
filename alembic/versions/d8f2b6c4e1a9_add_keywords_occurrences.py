"""Add keywords_occurrences

One row per occurrence of a keyword in the raw transcript of a segment (repetitions included, stop words not
removed, a flag is_in_stop_word instead), for the provisional and nominal calculations of the barometer
(dbt keywords_occurrence_counts). Filled by the import when KEYWORDS_OCCURRENCES=true.

Revision ID: d8f2b6c4e1a9
Revises: e5b7d9f1a3c6
Create Date: 2026-12-18

"""

from typing import Sequence, Union

import sqlalchemy as sa

from alembic import op

revision: str = "d8f2b6c4e1a9"
down_revision: Union[str, None] = "e5b7d9f1a3c6"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "keywords_occurrences",
        sa.Column("id", sa.Text(), primary_key=True),
        sa.Column("segment_id", sa.Text(), nullable=False),
        sa.Column("segment_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("channel_name", sa.String(), nullable=False),
        sa.Column("channel_title", sa.String(), nullable=True),
        sa.Column("channel_program", sa.String(), nullable=True),
        sa.Column("channel_program_type", sa.String(), nullable=True),
        sa.Column("program_metadata_id", sa.Text(), nullable=True),
        sa.Column("country", sa.Text(), nullable=True),
        sa.Column("keyword", sa.Text(), nullable=False),
        sa.Column("theme", sa.Text(), nullable=False),
        sa.Column("category", sa.Text(), nullable=True),
        sa.Column("timestamp_ms", sa.BigInteger(), nullable=True),
        sa.Column("is_timestamp_estimated", sa.Boolean(), nullable=False),
        sa.Column("char_start", sa.Integer(), nullable=False),
        sa.Column("matched_text", sa.Text(), nullable=False),
        sa.Column("context", sa.Text(), nullable=False),
        sa.Column("context_keyword_start", sa.Integer(), nullable=False),
        sa.Column("is_in_stop_word", sa.Boolean(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("(now() at time zone 'utc')"),
        ),
        sa.Column("updated_at", sa.DateTime(), nullable=True),
        if_not_exists=True,
    )
    op.create_index(
        "ix_keywords_occurrences_segment", "keywords_occurrences", ["segment_id", "segment_start"], if_not_exists=True
    )
    op.create_index(
        "ix_keywords_occurrences_channel_start",
        "keywords_occurrences",
        ["channel_name", "segment_start"],
        if_not_exists=True,
    )
    op.create_index(
        "ix_keywords_occurrences_segment_start", "keywords_occurrences", ["segment_start"], if_not_exists=True
    )


def downgrade() -> None:
    op.drop_table("keywords_occurrences")
