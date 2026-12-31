"""fix(db): migrate stable classic mods to score versions

Revision ID: 705ba752e68e
Revises: 0748015d58e1
Create Date: 2026-12-31 16:07:33.436238

"""

from collections.abc import Sequence

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "705ba752e68e"
down_revision: str | Sequence[str] | None = "0748015d58e1"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _sync_best_mods() -> None:
    op.execute(
        """
        UPDATE total_score_best_scores AS b
        JOIN scores AS s ON s.id = b.score_id
        SET b.mods = s.mods->'$[*].acronym'
        WHERE s.type = 'stable'
          AND JSON_CONTAINS(b.mods, JSON_QUOTE('CL')) <> JSON_CONTAINS(s.mods->'$[*].acronym', JSON_QUOTE('CL'))
        """
    )


def upgrade() -> None:
    op.execute(
        """
        UPDATE scores
        SET mods = CASE
            WHEN JSON_OVERLAPS(mods->'$[*].acronym', JSON_ARRAY('SV1', 'SV2'))
                THEN JSON_REMOVE(mods, REPLACE(
                    JSON_UNQUOTE(JSON_SEARCH(mods, 'one', 'CL', NULL, '$[*].acronym')), '.acronym', ''
                ))
            ELSE JSON_REPLACE(mods, JSON_UNQUOTE(JSON_SEARCH(mods, 'one', 'CL', NULL, '$[*].acronym')), 'SV1')
        END
        WHERE type = 'stable' AND JSON_CONTAINS(mods->'$[*].acronym', JSON_QUOTE('CL'))
        """
    )
    _sync_best_mods()


def downgrade() -> None:
    """Restore the legacy stable format. Removed CL settings cannot be recovered."""
    op.execute(
        """
        UPDATE scores
        SET mods = CASE
            WHEN JSON_CONTAINS(mods->'$[*].acronym', JSON_QUOTE('SV2'))
                THEN JSON_ARRAY_APPEND(mods, '$', JSON_OBJECT('acronym', 'CL'))
            ELSE JSON_REPLACE(mods, JSON_UNQUOTE(JSON_SEARCH(mods, 'one', 'SV1', NULL, '$[*].acronym')), 'CL')
        END
        WHERE type = 'stable' AND JSON_OVERLAPS(mods->'$[*].acronym', JSON_ARRAY('SV1', 'SV2'))
          AND NOT JSON_CONTAINS(mods->'$[*].acronym', JSON_QUOTE('CL'))
        """
    )
    _sync_best_mods()
