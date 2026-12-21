"""columns any_maillon added to factiva_articles

Revision ID: eca3290ad74b
Revises: 63656acfa7e6
Create Date: 2026-12-21 10:53:26.606890

"""
from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision = 'eca3290ad74b'
down_revision = '63656acfa7e6'
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ========================================
    # 1. Add causal link aggregation columns to factiva_articles (non-HRFP)
    # ========================================
    op.add_column(
        "factiva_articles",
        sa.Column("number_of_any_constat_no_hrfp", sa.Integer(), nullable=True),
    )
    op.add_column(
        "factiva_articles",
        sa.Column("number_of_any_cause_no_hrfp", sa.Integer(), nullable=True),
    )
    op.add_column(
        "factiva_articles",
        sa.Column("number_of_any_consequence_no_hrfp", sa.Integer(), nullable=True),
    )
    op.add_column(
        "factiva_articles",
        sa.Column("number_of_any_solution_no_hrfp", sa.Integer(), nullable=True),
    )

    # ========================================
    # 2. Add causal link aggregation columns to lemonde_ftp_articles (non-HRFP)
    # ========================================
    op.add_column(
        "lemonde_ftp_articles",
        sa.Column("number_of_any_constat_no_hrfp", sa.Integer(), nullable=True),
    )
    op.add_column(
        "lemonde_ftp_articles",
        sa.Column("number_of_any_cause_no_hrfp", sa.Integer(), nullable=True),
    )
    op.add_column(
        "lemonde_ftp_articles",
        sa.Column("number_of_any_consequence_no_hrfp", sa.Integer(), nullable=True),
    )
    op.add_column(
        "lemonde_ftp_articles",
        sa.Column("number_of_any_solution_no_hrfp", sa.Integer(), nullable=True),
    )


def downgrade() -> None:
    # Remove causal link aggregation columns from lemonde_ftp_articles
    op.drop_column("lemonde_ftp_articles", "number_of_any_solution_no_hrfp")
    op.drop_column("lemonde_ftp_articles", "number_of_any_consequence_no_hrfp")
    op.drop_column("lemonde_ftp_articles", "number_of_any_cause_no_hrfp")
    op.drop_column("lemonde_ftp_articles", "number_of_any_constat_no_hrfp")

    # Remove causal link aggregation columns from factiva_articles
    op.drop_column("factiva_articles", "number_of_any_solution_no_hrfp")
    op.drop_column("factiva_articles", "number_of_any_consequence_no_hrfp")
    op.drop_column("factiva_articles", "number_of_any_cause_no_hrfp")
    op.drop_column("factiva_articles", "number_of_any_constat_no_hrfp")


