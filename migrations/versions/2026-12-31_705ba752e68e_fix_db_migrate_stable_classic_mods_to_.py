"""fix(db): migrate stable classic mods to score versions

Revision ID: 705ba752e68e
Revises: 0748015d58e1
Create Date: 2026-12-31 16:07:33.436238

"""

from collections.abc import Sequence

from app.config import settings
from app.database import BestScore, Score, UserStatistics
from app.database.score import aggregate_user_pp, build_best_scores, rebuild_score_statistics, user_best_pp_query
from app.models.mods import init_mods, init_ranked_mods
from app.models.score import GameMode

from alembic import context, op
import sqlalchemy as sa
from sqlalchemy.orm import selectinload
from sqlmodel import Session, col, delete, select

# revision identifiers, used by Alembic.
revision: str = "705ba752e68e"
down_revision: str | Sequence[str] | None = "0748015d58e1"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _affected_maps() -> dict[tuple[int, GameMode], set[int]]:
    affected: dict[tuple[int, GameMode], set[int]] = {}
    rows = op.get_bind().execute(
        select(Score.user_id, Score.gamemode, Score.beatmap_id).where(Score.score_version_query() != "").distinct()
    )
    for user_id, mode, beatmap_id in rows:
        affected.setdefault((user_id, mode), set()).add(beatmap_id)
    return affected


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


def _rebuild_affected_statistics(affected: dict[tuple[int, GameMode], set[int]], *, legacy: bool = False) -> None:
    if not affected:
        return
    # Alembic does not run the API lifespan that loads the server's ranked-mod settings.
    init_mods()
    init_ranked_mods()
    with Session(op.get_bind()) as session:
        for (user_id, mode), maps in affected.items():
            scores = session.exec(
                select(Score)
                .where(Score.user_id == user_id, Score.gamemode == mode, col(Score.processed).is_(True))
                .options(selectinload(Score.beatmap))
            ).all()
            # Preserve other maps and the original score PP so a downgrade can restore eligible CL plays.
            session.exec(
                delete(BestScore).where(
                    col(BestScore.user_id) == user_id,
                    col(BestScore.gamemode) == mode,
                    col(BestScore.beatmap_id).in_(maps),
                )
            )
            session.add_all(
                build_best_scores(user_id, mode, [s for s in scores if s.beatmap_id in maps], legacy=legacy)
            )
            session.flush()
            statistics = session.get(UserStatistics, (user_id, mode))
            if statistics is None:
                continue
            rebuild_score_statistics(statistics, scores, include_versioned=legacy)
            bests = session.exec(user_best_pp_query(user_id, mode)).all()
            statistics.pp, statistics.hit_accuracy = aggregate_user_pp(bests)
            session.flush()


def upgrade() -> None:
    if context.is_offline_mode():
        raise RuntimeError("Online data checks are required to migrate stable CL scores")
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
    _rebuild_affected_statistics(_affected_maps())


def downgrade() -> None:
    """Restore the legacy stable format. Removed CL settings cannot be recovered."""
    if context.is_offline_mode():
        raise RuntimeError("Online data checks are required to restore stable CL scores")
    affected = _affected_maps()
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
    _backfill_bests()
    _rebuild_affected_statistics(affected, legacy=True)
