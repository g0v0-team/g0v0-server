from datetime import datetime, timedelta
from functools import partialmethod
import sqlite3
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from tests import mock_redis

from fastapi import BackgroundTasks
from pydantic_settings import BaseSettings
from sqlalchemy import create_engine
from sqlmodel import col

with patch.object(BaseSettings, "__init__", partialmethod(BaseSettings.__init__, _env_file=None)):
    from app.database import BestScore, Team, UserStatistics
    from app.database.statistics import UserStatisticsModel, get_rank
    from app.models.score import GameMode
    from app.router.v2 import ranking
    from app.service.ranking_cache_service import RankingCacheService


class TestRankingRestrictions(IsolatedAsyncioTestCase):
    def setUp(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        self.conn = engine.connect()
        self.addCleanup(self.conn.close)
        raw = self.conn.connection.driver_connection
        assert isinstance(raw, sqlite3.Connection)

        # Provide MySQL TIMESTAMPADD(SECOND, ...) for the actual restriction expression.
        def timestampadd(_unit, length, timestamp):
            return str(datetime.fromisoformat(timestamp) + timedelta(seconds=length))

        raw.create_function("timestampadd", 3, timestampadd)
        raw.executescript("""
            CREATE TABLE lazer_users (id INTEGER, country_code TEXT);
            CREATE TABLE lazer_user_statistics (user_id INTEGER, mode TEXT, pp REAL,
                                                ranked_score INTEGER, is_ranked BOOLEAN);
            CREATE TABLE user_account_history (user_id INTEGER, type TEXT, permanent BOOLEAN,
                                               length INTEGER, timestamp TEXT, SECOND TEXT);
            CREATE TABLE best_scores (user_id INTEGER, score_id INTEGER, gamemode TEXT);
            INSERT INTO lazer_users VALUES (1,'US'), (2,'US'), (3,'US'), (4,'JP'), (5,'US'), (6,'US'), (7,'US');
            INSERT INTO lazer_user_statistics VALUES
                (1,'OSU',700,700,1), (2,'OSU',600,600,1), (3,'OSU',500,100,1),
                (4,'OSU',400,200,1), (5,'OSU',300,300,1), (6,'OSU',200,400,0), (7,'OSU',0,500,1);
            INSERT INTO user_account_history VALUES
                (1,'RESTRICTION',1,0,'2020-01-01','SECOND'),
                (2,'RESTRICTION',0,7200,datetime('now','-1 hour'),'SECOND'),
                (3,'RESTRICTION',0,60,datetime('now','-1 hour'),'SECOND'),
                (4,'NOTE',1,0,'2020-01-01','SECOND');
            INSERT INTO best_scores VALUES (1,11,'OSU'), (2,12,'OSU'), (3,13,'OSU'), (4,14,'MANIA');
        """)
        self.db = AsyncMock()
        self.db.exec.side_effect = self.execute

    def execute(self, query):
        # Project only IDs to run real filters, sorting and pagination without loading ORM objects.
        if query.column_descriptions[0]["expr"] is UserStatistics:
            query = query.with_only_columns(col(UserStatistics.user_id))
        return self.conn.execute(query).scalars()

    async def test_live_and_refreshed_pages_agree(self):
        cases: list[tuple[ranking.SortType, str | None, list[int]]] = [
            ("performance", None, [3, 4, 5]),
            ("score", "us", [5, 3]),
        ]
        for sort, country, expected in cases:
            with self.subTest(sort=sort, country=country):
                redis = mock_redis({})
                cache = RankingCacheService(redis)
                with (
                    patch.object(ranking, "get_redis", return_value=redis),
                    patch.object(ranking, "get_ranking_cache_service", return_value=cache),
                    patch.object(
                        UserStatisticsModel, "transform", AsyncMock(side_effect=lambda uid, **_kw: {"user_id": uid})
                    ),
                ):
                    args = (self.db, BackgroundTasks(), GameMode.OSU, sort, None, country)
                    live = await ranking.get_user_ranking(*args)
                    await cache.refresh_ranking_cache(self.db, GameMode.OSU, sort, country, max_pages=1)
                    self.db.commit.assert_awaited_once()
                    self.db.commit.reset_mock()
                    self.db.exec.reset_mock()
                    cached = await ranking.get_user_ranking(*args)
                    self.db.exec.assert_not_awaited()
                    assert cached == {"total": len(expected), "ranking": [{"user_id": uid} for uid in expected]}
                    assert live == cached

    async def test_country_and_team_cache_pages_respect_sort(self):
        cache = RankingCacheService(mock_redis({}))
        mode = GameMode.OSU
        teams = [Team(id=i, name=str(i), short_name=str(i), leader_id=i) for i in (1, 2)]
        stats = [
            UserStatistics(user_id=1, mode=mode, pp=200, ranked_score=100),
            UserStatistics(user_id=2, mode=mode, pp=100, ranked_score=200),
        ]
        session = AsyncMock()
        rows = [[("JP", 1, 5, 100, 200), ("US", 1, 5, 200, 100)], teams, [stats[0]], [stats[1]]]
        session.exec.side_effect = [Mock(all=Mock(return_value=row)) for row in rows * 2]
        with patch.object(ranking, "get_ranking_cache_service", return_value=cache):
            cases: list[tuple[ranking.SortType, list[int]]] = [("performance", [1, 2]), ("score", [2, 1])]
            for sort, expected in cases * 2:
                bg = BackgroundTasks()
                countries = await ranking.get_country_ranking(session, bg, mode, sort, None)
                team_page = await ranking.get_team_ranking(session, bg, sort, mode, None)
                await bg()
                assert [row.code for row in countries.ranking] == [{1: "JP", 2: "US"}[i] for i in expected]
                assert [row.team_id for row in team_page.ranking] == expected
        assert session.exec.await_count == 8

    async def test_nonempty_page_beyond_cached_total_rechecks_eligible_players(self):
        redis = mock_redis({})
        cache = RankingCacheService(redis)
        mode = GameMode.OSU
        await cache.cache_stats(mode, "score", {"total": 0}, "US")
        await cache.cache_ranking(mode, "score", [{"user_id": 1}], "US")
        tasks = BackgroundTasks()
        with (
            patch.object(ranking, "get_redis", return_value=redis),
            patch.object(ranking, "get_ranking_cache_service", return_value=cache),
            patch.object(UserStatisticsModel, "transform", side_effect=lambda uid, **_kw: {"user_id": uid}),
        ):
            result = await ranking.get_user_ranking(self.db, tasks, mode, "score", None, "US")
            await tasks()
        assert result == {"ranking": [{"user_id": 5}, {"user_id": 3}], "total": 2}
        assert await cache.get_cached_ranking(mode, "score", "US") == result["ranking"]
        assert await cache.get_cached_stats(mode, "score", "US") == {"total": 2}

    async def test_shrinking_ranking_evicts_only_obsolete_pages(self):
        redis = mock_redis({})
        cache = RankingCacheService(redis)
        mode = GameMode.OSU
        await cache.cache_ranking(mode, "score", [{"user_id": 4}], "JP", 2)
        await cache.cache_ranking(mode, "score", [{"user_id": 3}], "US", 2)
        with patch.object(UserStatisticsModel, "transform", side_effect=lambda uid, **_kw: {"user_id": uid}):
            await cache.refresh_ranking_cache(self.db, mode, "score", "JP", max_pages=2)
            assert await cache.get_cached_ranking(mode, "score", "JP", 1) == [{"user_id": 4}]
            assert await cache.get_cached_ranking(mode, "score", "JP", 2) is None
            self.conn.exec_driver_sql("UPDATE lazer_user_statistics SET is_ranked = 0 WHERE user_id = 4")
            await cache.refresh_ranking_cache(self.db, mode, "score", "JP", max_pages=2)
        assert await cache.get_cached_ranking(mode, "score", "JP", 1) is None
        assert await cache.get_cached_ranking(mode, "score", "US", 2) == [{"user_id": 3}]
        # A page cached by an on-demand request can exceed the scheduled refresh depth.
        await cache.cache_ranking(mode, "score", [{"user_id": 4}], "JP", 3)
        self.db.exec.reset_mock()
        with (
            patch.object(ranking, "get_redis", return_value=redis),
            patch.object(ranking, "get_ranking_cache_service", return_value=cache),
        ):
            result = await ranking.get_user_ranking(self.db, BackgroundTasks(), mode, "score", None, "JP", 3)
        assert result == {"ranking": [], "total": 0}
        self.db.exec.assert_awaited()

    async def test_refresh_evicts_on_demand_page_containing_newly_restricted_player(self):
        redis = mock_redis({})
        cache = RankingCacheService(redis)
        mode = GameMode.OSU
        for uid in range(10, 59):
            self.conn.exec_driver_sql("INSERT INTO lazer_users VALUES (?, 'US')", (uid,))
            self.conn.exec_driver_sql("INSERT INTO lazer_user_statistics VALUES (?,'OSU',900,900,1)", (uid,))
        await cache.cache_ranking(mode, "performance", [{"user_id": 4}, {"user_id": 5}], page=2)
        self.conn.exec_driver_sql("INSERT INTO user_account_history VALUES (5,'RESTRICTION',1,0,'2020-01-01','SECOND')")
        with (
            patch.object(ranking, "get_redis", return_value=redis),
            patch.object(ranking, "get_ranking_cache_service", return_value=cache),
            patch.object(UserStatisticsModel, "transform", side_effect=lambda uid, **_kw: {"user_id": uid}),
        ):
            await cache.refresh_ranking_cache(self.db, mode, "performance", max_pages=1)
            result = await ranking.get_user_ranking(self.db, BackgroundTasks(), mode, "performance", None, None, 2)
        assert result == {"ranking": [{"user_id": 4}], "total": 51}

    async def test_rank_changes_between_pages_do_not_duplicate_or_skip_players(self):
        mode = GameMode.OSU
        cache = RankingCacheService(mock_redis({}))
        for uid in range(10, 58):
            self.conn.exec_driver_sql("INSERT INTO lazer_users VALUES (?, 'US')", (uid,))
            self.conn.exec_driver_sql("INSERT INTO lazer_user_statistics VALUES (?,'OSU',?,?,1)", (uid, uid, uid))

        def commit():
            if self.db.commit.await_count == 1:
                self.conn.exec_driver_sql("UPDATE lazer_user_statistics SET pp=1000 WHERE user_id=10")
            self.conn.commit()

        self.db.commit.side_effect = commit
        with patch.object(UserStatisticsModel, "transform", side_effect=lambda uid, **_kw: {"user_id": uid}):
            await cache.refresh_ranking_cache(self.db, mode, "performance", max_pages=2)
        first = await cache.get_cached_ranking(mode, "performance", page=1)
        second = await cache.get_cached_ranking(mode, "performance", page=2)
        assert first
        assert second
        assert [entry["user_id"] for entry in first + second] == [3, 4, 5, *range(57, 9, -1)]

    async def test_failed_ranking_page_rolls_back_before_next_page(self):
        redis = mock_redis({})
        cache = RankingCacheService(redis)
        events = []

        def write(key, _value, **_kwargs):
            if key.endswith(":page:1"):
                raise RuntimeError("cache write failed")
            if key.endswith(":page:2"):
                events.append("cached")

        redis.set.side_effect = write
        self.db.rollback.side_effect = lambda: events.append("rollback")
        self.db.commit.side_effect = lambda: events.append("commit")
        self.db.exec.side_effect = [
            Mock(one=lambda: 51),
            Mock(all=lambda: list(range(1, 52))),
            Mock(all=lambda: list(range(1, 51))),
            Mock(all=lambda: [51]),
        ]
        with (
            patch.object(UserStatisticsModel, "transform", side_effect=lambda uid, **_kw: {"user_id": uid}),
            patch("app.service.ranking_cache_service.asyncio.sleep"),
        ):
            await cache.refresh_ranking_cache(self.db, GameMode.OSU, "score", max_pages=2)
        assert events == ["rollback", "cached", "commit"]

    async def test_country_rank_has_no_gaps(self):
        for uid, expected in ((1, None), (2, None), (3, 1), (5, 2)):
            stats = UserStatistics(user_id=uid, mode=GameMode.OSU)
            assert await get_rank(self.db, stats, "US") == expected

    def test_top_scores(self):
        assert self.execute(BestScore.ranked_score_ids(GameMode.OSU)).all() == [13]
