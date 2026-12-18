"""fix(db): correct Spanish and Italian beatmap language IDs

Revision ID: 560f36e6331c
Revises: 001c4010ce30
Create Date: 2026-12-18 16:40:26.449240

"""

from collections.abc import Sequence

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "560f36e6331c"
down_revision: str | Sequence[str] | None = "001c4010ce30"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _swap_language_names() -> None:
    # SQLAlchemy persisted the member names chosen by the old ID mapping.
    op.execute(
        """
        UPDATE beatmapsets
        SET beatmap_language = CASE beatmap_language
            WHEN 'ITALIAN' THEN 'SPANISH'
            WHEN 'SPANISH' THEN 'ITALIAN'
        END
        WHERE beatmap_language IN ('ITALIAN', 'SPANISH')
        """
    )


def upgrade() -> None:
    _swap_language_names()


def downgrade() -> None:
    _swap_language_names()
