"""fix(db): migrate stable classic mods to score versions

Revision ID: 705ba752e68e
Revises: 0748015d58e1
Create Date: 2026-12-31 16:07:33.436238

"""

from collections.abc import Sequence

from app.config import settings
from app.database import Score, UserStatistics
from app.database.score import rebuild_score_statistics

from alembic import op
import sqlalchemy as sa
from sqlalchemy.orm import selectinload
from sqlmodel import Session, col, select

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


def _backfill_bests() -> None:
    # A previous personal best can have lost its row when another mod combination overtook it.
    # Restrict candidates to the current map revision and normalize the acronym set before ranking.
    op.execute("CREATE TEMPORARY TABLE version_bests LIKE total_score_best_scores")
    try:
        op.get_bind().execute(
            sa.text(
                """
            INSERT INTO version_bests (user_id, score_id, beatmap_id, gamemode, total_score, mods, `rank`)
            WITH candidates AS (
                SELECT s.id, s.user_id, s.beatmap_id, s.gamemode, s.total_score, s.`rank`,
                       CONCAT('[', COALESCE(GROUP_CONCAT(DISTINCT JSON_QUOTE(m.acronym)
                           ORDER BY m.acronym SEPARATOR ','), ''), ']') AS mods
                FROM scores AS s
                JOIN beatmaps AS b ON b.id = s.beatmap_id AND b.checksum = s.map_md5
                LEFT JOIN JSON_TABLE(s.mods, '$[*]' COLUMNS (
                    acronym VARCHAR(16) PATH '$.acronym'
                )) AS m ON TRUE
                WHERE s.passed AND s.processed AND b.deleted_at IS NULL
                  AND (:enable_all
                       OR b.beatmap_status IN ('RANKED', 'APPROVED', 'QUALIFIED', 'LOVED'))
                GROUP BY s.id
            ), ranked AS (
                SELECT candidates.*, ROW_NUMBER() OVER (
                    PARTITION BY user_id, beatmap_id, gamemode, mods ORDER BY total_score DESC, id
                ) AS position
                FROM candidates
            )
            SELECT user_id, id, beatmap_id, gamemode, total_score, mods, `rank`
            FROM ranked WHERE position = 1
            """
            ),
            {"enable_all": settings.enable_all_beatmap_leaderboard},
        )
        op.execute(
            """
            DELETE b FROM total_score_best_scores AS b
            LEFT JOIN version_bests AS v ON v.score_id = b.score_id
            WHERE v.score_id IS NULL
            """
        )
        op.execute(
            """
            INSERT INTO total_score_best_scores (user_id, score_id, beatmap_id, gamemode, total_score, mods, `rank`)
            SELECT user_id, score_id, beatmap_id, gamemode, total_score, mods, `rank` FROM version_bests
            AS v ON DUPLICATE KEY UPDATE mods = v.mods, total_score = v.total_score, `rank` = v.`rank`
            """
        )
    finally:
        op.execute("DROP TEMPORARY TABLE version_bests")


def _rebuild_affected_statistics() -> None:
    # Only accounts with versioned scores could have mixed the three scoring systems.
    with Session(op.get_bind()) as session:
        affected = session.exec(
            select(Score.user_id, Score.gamemode).where(Score.score_version_query() != "").distinct()
        ).all()
        for user_id, mode in affected:
            statistics = session.get(UserStatistics, (user_id, mode))
            if statistics is None:
                continue
            scores = session.exec(
                select(Score)
                .where(Score.user_id == user_id, Score.gamemode == mode, col(Score.processed).is_(True))
                .options(selectinload(Score.beatmap))
            ).all()
            rebuild_score_statistics(statistics, scores)
            session.flush()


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
    _backfill_bests()
    _rebuild_affected_statistics()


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
