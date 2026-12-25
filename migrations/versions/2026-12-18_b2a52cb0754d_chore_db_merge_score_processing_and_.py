"""chore(db): merge score processing and presence heads

Revision ID: b2a52cb0754d
Revises: 18bf170923c0, 92001bda7d85
Create Date: 2026-12-18 16:32:40.250181

"""

from collections.abc import Sequence

# revision identifiers, used by Alembic.
revision: str = "b2a52cb0754d"
down_revision: str | Sequence[str] | None = ("18bf170923c0", "92001bda7d85")
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    pass


def downgrade() -> None:
    """Downgrade schema."""
    pass
