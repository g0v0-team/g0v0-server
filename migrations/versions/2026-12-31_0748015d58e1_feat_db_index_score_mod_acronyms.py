"""feat(db): index score mod acronyms

Revision ID: 0748015d58e1
Revises: b2a52cb0754d
Create Date: 2026-12-31 16:06:51.325150

"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision: str = "0748015d58e1"
down_revision: str | Sequence[str] | None = "b2a52cb0754d"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_index(
        "idx_score_mod_acronym",
        "scores",
        [sa.text("(CAST(JSON_EXTRACT(mods, '$[*].acronym') AS CHAR(16) ARRAY))")],
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("idx_score_mod_acronym", table_name="scores")
