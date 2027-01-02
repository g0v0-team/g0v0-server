"""fix(db): persist chat message reservations

Revision ID: 3c2d146ce40b
Revises: b2a52cb0754d
Create Date: 2027-01-02 16:31:47.299647

"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa

# revision identifiers, used by Alembic.
revision: str = "3c2d146ce40b"
down_revision: str | Sequence[str] | None = "b2a52cb0754d"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "chat_message_counter",
        sa.Column("id", sa.Integer(), autoincrement=False, nullable=False),
        sa.Column("last_id", sa.Integer(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
    )
    op.execute(
        "INSERT INTO chat_message_counter (id, last_id) SELECT 1, COALESCE(MAX(message_id), 0) FROM chat_messages"
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_table("chat_message_counter")
