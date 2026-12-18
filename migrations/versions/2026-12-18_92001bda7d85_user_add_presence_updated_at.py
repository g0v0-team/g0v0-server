"""user: add presence_updated_at

Revision ID: 92001bda7d85
Revises: 001c4010ce30
Create Date: 2026-12-18 22:24:01.871759

"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision: str = "92001bda7d85"
down_revision: str | Sequence[str] | None = "001c4010ce30"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column(
        "lazer_users",
        sa.Column("presence_updated_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_column("lazer_users", "presence_updated_at")
