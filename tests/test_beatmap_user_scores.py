from functools import partialmethod
import sqlite3
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic_settings import BaseSettings
from sqlalchemy import create_engine
from sqlmodel import col

# Import the routes without loading a developer's local settings file.
with patch.object(BaseSettings, "__init__", partialmethod(BaseSettings.__init__, _env_file=None)):
    from app.const import NEW_SCORE_FORMAT_VER
    from app.database import Beatmap, Score
    from app.database.user_account_history import UserAccountHistory, UserAccountHistoryType
    from app.dependencies.database import get_db
    from app.dependencies.rate_limit import LIMITERS
    from app.dependencies.user import get_optional_user
    from app.models.score import GameMode
    from app.router.v2.score import ScoreModel, router


class TestBeatmapUserScores(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db = AsyncMock()
        self.db.exec.return_value = Mock()
        self.db.exec.return_value.all.return_value = []
        app = FastAPI()
        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db
        app.dependency_overrides[get_optional_user] = lambda: None
        for limiter in LIMITERS:
            app.dependency_overrides[limiter.dependency] = lambda: None
        self.client = AsyncClient(transport=ASGITransport(app=app), base_url="http://test")
        self.addAsyncCleanup(self.client.aclose)

    async def test_empty_scores_with_client_mode(self):
        response = await self.client.get("/api/v2/beatmaps/1/scores/users/2/all?mode=osurx")

        assert response.status_code == 200
        assert response.json() == {"scores": []}
        query = self.db.exec.call_args.args[0]
        assert GameMode.OSURX in query.compile().params.values()

    async def test_ruleset_takes_priority_and_preserves_score_format(self):
        score = AsyncMock()
        self.db.exec.return_value.all.return_value = [score]
        for version in (NEW_SCORE_FORMAT_VER - 1, NEW_SCORE_FORMAT_VER):
            with self.subTest(version=version):
                score.to_resp.return_value = {"id": 3}
                response = await self.client.get(
                    "/api/v2/beatmaps/1/scores/users/2/all?ruleset=osu&mode=osurx",
                    headers={"x-api-version": str(version)},
                )

                assert response.status_code == 200
                assert response.json() == {"scores": [{"id": 3}]}
                score.to_resp.assert_awaited_with(self.db, version, includes=ScoreModel.DEFAULT_SCORE_INCLUDES)
                params = self.db.exec.call_args.args[0].compile().params.values()
                assert GameMode.OSU in params
                assert GameMode.OSURX not in params

    async def test_actual_query_filters_scores(self):
        # Run the real SQL expression (only the result projection is replaced)
        # against minimal, synthetic tables; no production connection or schema.
        engine = create_engine("sqlite://")
        with engine.connect() as connection:
            self.addCleanup(engine.dispose)
            raw_connection = connection.connection.driver_connection
            assert isinstance(raw_connection, sqlite3.Connection)
            # MySQL's timestampadd(SECOND, ...) is not available in SQLite.
            # The fixture checks permanent restrictions only, not timed expiry.
            raw_connection.create_function("timestampadd", 3, lambda _unit, _length, timestamp: timestamp)
            connection.exec_driver_sql(
                "CREATE TABLE scores (id INTEGER, beatmap_id INTEGER, user_id INTEGER, "
                "gamemode TEXT, passed BOOLEAN, total_score INTEGER)"
            )
            connection.exec_driver_sql("CREATE TABLE beatmaps (id INTEGER, mode TEXT)")
            connection.exec_driver_sql(
                "CREATE TABLE user_account_history (user_id INTEGER, type TEXT, permanent BOOLEAN, "
                "length INTEGER, timestamp TEXT, SECOND TEXT)"
            )

            def bound(column, value):
                processor = column.type.bind_processor(engine.dialect)
                return processor(value) if processor else value

            osu = bound(col(Score.gamemode), GameMode.OSU)
            rx = bound(col(Score.gamemode), GameMode.OSURX)
            restriction = bound(col(UserAccountHistory.type), UserAccountHistoryType.RESTRICTION)
            connection.exec_driver_sql(
                "INSERT INTO beatmaps VALUES (?, ?)",
                [(1, bound(col(Beatmap.mode), GameMode.OSU)), (2, bound(col(Beatmap.mode), GameMode.TAIKO))],
            )
            connection.exec_driver_sql(
                "INSERT INTO scores VALUES (?, ?, ?, ?, ?, ?)",
                [
                    (10, 1, 2, osu, True, 100),
                    (11, 1, 2, osu, True, 200),
                    (12, 1, 2, rx, True, 300),
                    (13, 1, 2, osu, False, 400),
                    (14, 2, 2, osu, True, 500),
                    (15, 1, 3, osu, True, 600),
                    (16, 1, 8, osu, True, 700),
                ],
            )
            connection.exec_driver_sql(
                "INSERT INTO user_account_history VALUES (?, ?, ?, ?, ?, ?)",
                (8, restriction, True, 0, "2025-01-01 00:00:00", "SECOND"),
            )

            async def execute(query):
                result = Mock()
                if query.column_descriptions[0]["entity"] is Beatmap:
                    result.first.return_value = connection.execute(query).scalar_one_or_none()
                    return result
                ids = connection.execute(query.with_only_columns(col(Score.id))).scalars().all()
                result.all.return_value = [Mock(to_resp=AsyncMock(return_value={"id": score_id})) for score_id in ids]
                return result

            self.db.exec.side_effect = execute
            for path, expected in (
                ("/api/v2/beatmaps/1/scores/users/2/all", [11, 10]),
                ("/api/v2/beatmaps/1/scores/users/2/all?mode=osu", [11, 10]),
                ("/api/v2/beatmaps/1/scores/users/2/all?mode=osurx", [12]),
                ("/api/v2/beatmaps/1/scores/users/2/all?ruleset=osu&mode=osurx", [11, 10]),
                ("/api/v2/beatmaps/2/scores/users/2/all", []),
                ("/api/v2/beatmaps/99/scores/users/2/all", []),
                ("/api/v2/beatmaps/1/scores/users/8/all?mode=osu", []),
            ):
                with self.subTest(path=path):
                    response = await self.client.get(path)
                    assert response.status_code == 200
                    assert response.json() == {"scores": [{"id": score_id} for score_id in expected]}

    async def test_invalid_mode_is_rejected_before_query(self):
        response = await self.client.get("/api/v2/beatmaps/1/scores/users/2/all?mode=not-a-ruleset")
        assert response.status_code == 422
        self.db.exec.assert_not_awaited()

    async def test_openapi_scores_collection(self):
        response = await self.client.get("/openapi.json")
        assert response.status_code == 200
        spec = response.json()
        operation = spec["paths"]["/api/v2/beatmaps/{beatmap_id}/scores/users/{user_id}/all"]["get"]
        schema = operation["responses"]["200"]["content"]["application/json"]["schema"]
        if "$ref" in schema:
            schema = spec["components"]["schemas"][schema["$ref"].rsplit("/", 1)[-1]]
        assert schema["type"] == "object"
        assert "scores" in schema["properties"]
        assert {"mode", "ruleset"} <= {param["name"] for param in operation["parameters"]}
