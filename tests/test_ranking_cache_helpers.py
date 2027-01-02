"""Regression tests for ranking tie-breakers and cache key separation.

Covers the second-round review findings: PP ranks keep the historical
``total_score`` tie-breaker so existing ``RankHistory`` snapshots stay
comparable, and country/team ranking cache entries are keyed by sort.
"""

from functools import partialmethod
from unittest import TestCase
from unittest.mock import patch

from pydantic_settings import BaseSettings
from sqlalchemy import create_engine
from sqlalchemy.dialects import mysql
from sqlmodel import col, select

# Import the modules without loading a developer's local settings file.
with patch.object(BaseSettings, "__init__", partialmethod(BaseSettings.__init__, _env_file=None)):
    from app.database.statistics import UserStatistics, pp_rank_order
    from app.models.score import GameMode
    from app.service.ranking_cache_service import RankingCacheService
    from app.service.ranking_service import _ranking_order
    from app.service.user_cache_service import UserCacheService


class TestRankingTieBreaker(TestCase):
    def test_pp_rank_order_uses_total_score_before_user_id(self):
        engine = create_engine("sqlite://")
        with engine.connect() as connection:
            self.addCleanup(engine.dispose)
            connection.exec_driver_sql(
                "CREATE TABLE lazer_user_statistics ("
                "user_id INTEGER, mode VARCHAR, pp REAL, total_score INTEGER, is_ranked BOOLEAN"
                ")"
            )
            connection.exec_driver_sql(
                "INSERT INTO lazer_user_statistics VALUES "
                "(10, 'osu', 100.0, 500, 1), "
                "(2, 'osu', 100.0, 900, 1), "
                "(3, 'osu', 100.0, 900, 1), "
                "(4, 'osu', 90.0, 9999, 1)"
            )
            stmt = select(col(UserStatistics.user_id)).where(UserStatistics.pp > 0).order_by(*pp_rank_order())
            user_ids = [row[0] for row in connection.execute(stmt)]
            assert user_ids == [2, 3, 10, 4]

    def test_ranking_page_order_matches_rank_windows(self):
        stmt = select(UserStatistics.user_id).order_by(*_ranking_order("performance"))
        sql = str(stmt.compile(dialect=mysql.dialect()))
        assert (
            "ORDER BY lazer_user_statistics.pp DESC, lazer_user_statistics.total_score DESC, "
            "lazer_user_statistics.user_id ASC"
        ) in sql


class TestRankingCacheKeys(TestCase):
    def test_country_cache_key_includes_sort(self):
        service = RankingCacheService.__new__(RankingCacheService)
        performance = service._get_country_cache_key(GameMode.OSU, "performance", 1)
        score = service._get_country_cache_key(GameMode.OSU, "score", 1)
        assert performance != score
        assert ":performance:" in performance
        assert ":score:" in score

    def test_team_cache_key_includes_sort(self):
        service = RankingCacheService.__new__(RankingCacheService)
        performance = service._get_team_cache_key(GameMode.OSU, "performance", 1, "3")
        score = service._get_team_cache_key(GameMode.OSU, "score", 1, "3")
        assert performance != score
        assert performance == "team_ranking:v3:osu:performance:page:1"
        assert score == "team_ranking:v3:osu:score:page:1"
        assert service._get_team_stats_cache_key(GameMode.OSU, "performance", "3") != service._get_team_stats_cache_key(
            GameMode.OSU, "score", "3"
        )

    def test_scores_key_mode_matching(self):
        service = UserCacheService.__new__(UserCacheService)
        osu_key = service._get_user_scores_cache_key(1, "recent", False, GameMode.OSU, 100, 0, False)
        osurx_key = service._get_user_scores_cache_key(1, "recent", False, GameMode.OSURX, 100, 0, False)
        default_key = service._get_user_scores_cache_key(1, "recent", False, None, 100, 0, False)

        assert service._scores_key_matches_mode(osu_key, GameMode.OSU)
        assert not service._scores_key_matches_mode(osu_key, GameMode.TAIKO)
        assert not service._scores_key_matches_mode(osurx_key, GameMode.OSU)
        # A key cached without an explicit mode was computed for the user's
        # default playmode, so any mode-scoped invalidation must remove it.
        assert service._scores_key_matches_mode(default_key, GameMode.OSU)
        assert service._scores_key_matches_mode(default_key, GameMode.TAIKO)
