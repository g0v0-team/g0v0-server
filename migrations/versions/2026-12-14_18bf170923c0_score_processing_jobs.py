"""Persist unfinished score processing across server restarts."""

from alembic import op
import sqlalchemy as sa

revision = "18bf170923c0"
down_revision = "001c4010ce30"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "score_processing_jobs",
        sa.Column("score_id", sa.BigInteger(), sa.ForeignKey("scores.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("stage", sa.String(16), primary_key=True),
        sa.Column("available_at", sa.DateTime(), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("payload", sa.JSON(), nullable=True),
    )
    op.create_index(
        "ix_score_processing_jobs_available", "score_processing_jobs", ["available_at", "score_id", "stage"]
    )


def downgrade() -> None:
    op.drop_table("score_processing_jobs")
