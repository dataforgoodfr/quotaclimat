"""adding columns any_* and climat_solutions in keywords

Revision ID: 3b9296a76538
Revises: d8f2b6c4e1a9
Create Date: 2026-12-21 10:41:30.625294

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '3b9296a76538'
down_revision: Union[str, None] = 'd8f2b6c4e1a9'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column('keywords', sa.Column('number_of_any_constat', sa.Integer(), nullable=True))
    op.add_column('keywords', sa.Column('number_of_any_cause', sa.Integer(), nullable=True))
    op.add_column('keywords', sa.Column('number_of_any_consequence', sa.Integer(), nullable=True))
    op.add_column('keywords', sa.Column('number_of_any_solution', sa.Integer(), nullable=True))
    op.add_column('keywords', sa.Column('number_of_changement_climatique_solutions', sa.Integer(), nullable=True))


def downgrade() -> None:
    op.drop_column('keywords', 'number_of_changement_climatique_solutions')
    op.drop_column('keywords', 'number_of_any_solution')
    op.drop_column('keywords', 'number_of_any_consequence')
    op.drop_column('keywords', 'number_of_any_cause')
    op.drop_column('keywords', 'number_of_any_constat')
