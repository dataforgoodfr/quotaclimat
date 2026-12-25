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
    # 1. Add causal link predictions for at least one crisis to factiva_articles
    # ========================================
    op.add_column(
        "factiva_articles",
        sa.Column("predict_at_least_one_constat", sa.Boolean(), nullable=True),
    )
    op.add_column(
        "factiva_articles",
        sa.Column("predict_at_least_one_cause", sa.Boolean(), nullable=True),
    )
    op.add_column(
        "factiva_articles",
        sa.Column("predict_at_least_one_consequence", sa.Boolean(), nullable=True),
    )
    op.add_column(
        "factiva_articles",
        sa.Column("predict_at_least_one_solution", sa.Boolean(), nullable=True),
    )


def downgrade() -> None:
    # Remove causal link predictions for at least one crisis from factiva_articles
    op.drop_column("factiva_articles", "predict_at_least_one_solution")
    op.drop_column("factiva_articles", "predict_at_least_one_consequence")
    op.drop_column("factiva_articles", "predict_at_least_one_cause")
    op.drop_column("factiva_articles", "predict_at_least_one_constat")


