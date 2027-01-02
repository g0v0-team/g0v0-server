"""Score database models and related utilities.

This module provides models for player scores including solo and multiplayer
scores, with support for PP calculations, leaderboards, and transformations.
"""

from collections.abc import Sequence
from datetime import datetime
from functools import lru_cache
import json
import math
from typing import TYPE_CHECKING, Any, ClassVar, NotRequired, TypedDict

from app.calculating import (
    calculate_pp_weight,
    calculate_score_to_level,
    calculate_weighted_acc,
    calculate_weighted_pp,
    clamp,
    get_display_score,
    pre_fetch_and_calculate_pp,
)
from app.calculating.osu import calculate_accuracy, calculate_rank
from app.config import settings
from app.const import NEW_SCORE_FORMAT_VER
from app.helpers import utcnow
from app.log import log
from app.models.beatmap import BeatmapRankStatus
from app.models.error import ErrorType, RequestError
from app.models.events.score import ScoreDeletedEvent
from app.models.model import (
    CurrentUserAttributes,
    PinAttributes,
    RespWithCursor,
    UTCBaseModel,
)
from app.models.mods import APIMod, get_mod_multiplier_calculator, get_speed_rate, mod_to_save, mods_can_get_pp
from app.models.score import (
    GameMode,
    HitResult,
    LeaderboardType,
    Rank,
    ScoreData,
    ScoreStatistics,
    ScoreVersion,
    SoloScoreSubmissionInfo,
)
from app.models.scoring_mode import ScoringMode
from app.plugins import hub
from app.storage import StorageService

from ._base import DatabaseModel, OnDemand, included, ondemand
from .beatmap import Beatmap, BeatmapDict, BeatmapModel
from .beatmap_playcounts import BeatmapPlaycounts
from .beatmapset import BeatmapsetDict, BeatmapsetModel
from .best_scores import BestScore
from .counts import MonthlyPlaycounts
from .events import Event, EventType
from .playlist_best_score import PlaylistBestScore
from .relationship import (
    Relationship as DBRelationship,
    RelationshipType,
)
from .score_token import ScoreToken
from .statistics import UserStatistics
from .team import TeamMember
from .total_score_best_scores import TotalScoreBestScore
from .user import User, UserDict, UserModel

from pydantic import BaseModel, field_serializer, field_validator
from redis.asyncio import Redis
from sqlalchemy import Boolean, Column, DateTime, Index, Integer, and_, case, exists
from sqlalchemy.ext.asyncio import AsyncAttrs
from sqlalchemy.orm import Mapped, aliased, selectinload
from sqlalchemy.sql.elements import ColumnElement
from sqlalchemy.sql.selectable import Subquery
from sqlmodel import JSON, BigInteger, Field, ForeignKey, Relationship, SQLModel, col, func, select, text, true
from sqlmodel.ext.asyncio.session import AsyncSession

if TYPE_CHECKING:
    from app.fetcher import Fetcher

logger = log("Score")


class ScoreDict(TypedDict):
    """TypedDict representation of a score for API responses."""

    beatmap_id: int
    id: int
    rank: Rank
    type: str
    user_id: int
    accuracy: float
    build_id: int | None
    ended_at: datetime
    has_replay: bool
    max_combo: int
    passed: bool
    pp: float | None
    started_at: datetime
    total_score: int
    maximum_statistics: ScoreStatistics
    mods: list[APIMod]
    classic_total_score: int | None
    preserve: bool
    processed: bool
    ranked: bool
    playlist_item_id: NotRequired[int | None]
    room_id: NotRequired[int | None]
    best_id: NotRequired[int | None]
    legacy_perfect: NotRequired[bool]
    is_perfect_combo: NotRequired[bool]
    ruleset_id: NotRequired[int]
    statistics: NotRequired[ScoreStatistics]
    beatmapset: NotRequired[BeatmapsetDict]
    beatmap: NotRequired[BeatmapDict]
    current_user_attributes: NotRequired[CurrentUserAttributes]
    position: NotRequired[int | None]
    scores_around: NotRequired["ScoreAround | None"]
    rank_country: NotRequired[int | None]
    rank_global: NotRequired[int | None]
    user: NotRequired[UserDict]
    weight: NotRequired[float | None]

    # ScoreResp fields
    legacy_total_score: NotRequired[int]


class ScoreModel(AsyncAttrs, DatabaseModel[ScoreDict]):
    """Base model for scores with transformation support."""

    # https://github.com/ppy/osu-web/blob/master/app/Transformers/ScoreTransformer.php#L72-L84
    MULTIPLAYER_SCORE_INCLUDE: ClassVar[list[str]] = ["playlist_item_id", "room_id", "solo_score_id"]
    MULTIPLAYER_BASE_INCLUDES: ClassVar[list[str]] = [
        "user.country",
        "user.cover",
        "user.team",
        *MULTIPLAYER_SCORE_INCLUDE,
    ]
    USER_PROFILE_INCLUDES: ClassVar[list[str]] = ["beatmap", "beatmapset", "user"]

    DEFAULT_SCORE_INCLUDES: ClassVar[list[str]] = ["user", "user.country", "user.cover", "user.team"]

    # 基本字段
    beatmap_id: int = Field(index=True, foreign_key="beatmaps.id")
    id: int = Field(default=None, sa_column=Column(BigInteger, autoincrement=True, primary_key=True))
    rank: Rank
    type: str
    user_id: int = Field(
        default=None,
        sa_column=Column(
            Integer,
            ForeignKey("lazer_users.id"),
            index=True,
        ),
    )
    accuracy: float
    build_id: int | None = Field(default=None)
    ended_at: datetime = Field(sa_column=Column(DateTime))
    has_replay: bool = Field(sa_column=Column(Boolean))
    max_combo: int
    passed: bool = Field(sa_column=Column(Boolean))
    pp: float = Field(default=0.0)
    started_at: datetime = Field(sa_column=Column(DateTime))
    total_score: int = Field(default=0, sa_column=Column(BigInteger))
    maximum_statistics: ScoreStatistics = Field(sa_column=Column(JSON), default_factory=dict)
    mods: list[APIMod] = Field(sa_column=Column(JSON))
    total_score_without_mods: int = Field(default=0, sa_column=Column(BigInteger))

    # solo
    classic_total_score: int | None = Field(default=0, sa_column=Column(BigInteger))
    preserve: bool = Field(default=True, sa_column=Column(Boolean))
    processed: bool = Field(default=False)
    ranked: bool = Field(default=False)

    # multiplayer
    playlist_item_id: OnDemand[int | None] = Field(default=None)
    room_id: OnDemand[int | None] = Field(default=None)

    @included
    @staticmethod
    async def best_id(
        session: AsyncSession,
        score: "Score",
    ) -> int | None:
        return await get_best_id(session, score.id)

    @included
    @staticmethod
    async def legacy_perfect(
        _session: AsyncSession,
        score: "Score",
    ) -> bool:
        await score.awaitable_attrs.beatmap
        return score.max_combo == score.beatmap.max_combo

    @included
    @staticmethod
    async def is_perfect_combo(
        _session: AsyncSession,
        score: "Score",
    ) -> bool:
        await score.awaitable_attrs.beatmap
        return score.max_combo == score.beatmap.max_combo

    @included
    @staticmethod
    async def ruleset_id(
        _session: AsyncSession,
        score: "Score",
    ) -> int:
        return int(score.gamemode)

    @included
    @staticmethod
    async def statistics(
        _session: AsyncSession,
        score: "Score",
    ) -> ScoreStatistics:
        stats = {
            HitResult.MISS: score.nmiss,
            HitResult.MEH: score.n50,
            HitResult.OK: score.n100,
            HitResult.GREAT: score.n300,
            HitResult.PERFECT: score.ngeki,
            HitResult.GOOD: score.nkatu,
        }
        if score.nlarge_tick_miss is not None:
            stats[HitResult.LARGE_TICK_MISS] = score.nlarge_tick_miss
        if score.nslider_tail_hit is not None:
            stats[HitResult.SLIDER_TAIL_HIT] = score.nslider_tail_hit
        if score.nsmall_tick_hit is not None:
            stats[HitResult.SMALL_TICK_HIT] = score.nsmall_tick_hit
        if score.nlarge_tick_hit is not None:
            stats[HitResult.LARGE_TICK_HIT] = score.nlarge_tick_hit
        return stats

    @ondemand
    @staticmethod
    async def beatmapset(
        _session: AsyncSession,
        score: "Score",
        includes: list[str] | None = None,
    ) -> BeatmapsetDict:
        await score.awaitable_attrs.beatmap
        return await BeatmapsetModel.transform(score.beatmap.beatmapset, includes=includes)

    # reorder beatmapset and beatmap
    # https://github.com/ppy/osu/blob/d8900defd34690de92be3406003fb3839fc0df1d/osu.Game/Online/API/Requests/Responses/SoloScoreInfo.cs#L111-L112
    @ondemand
    @staticmethod
    async def beatmap(
        _session: AsyncSession,
        score: "Score",
        includes: list[str] | None = None,
    ) -> BeatmapDict:
        await score.awaitable_attrs.beatmap
        return await BeatmapModel.transform(score.beatmap, includes=includes)

    @ondemand
    @staticmethod
    async def current_user_attributes(
        _session: AsyncSession,
        score: "Score",
    ) -> CurrentUserAttributes:
        return CurrentUserAttributes(pin=PinAttributes(is_pinned=bool(score.pinned_order), score_id=score.id))

    @ondemand
    @staticmethod
    async def position(
        session: AsyncSession,
        score: "Score",
    ) -> int | None:
        return await get_score_position_by_id(
            session,
            score.beatmap_id,
            score.id,
            mode=score.gamemode,
            user=score.user,
            score_version=score.score_version,
        )

    @ondemand
    @staticmethod
    async def scores_around(
        session: AsyncSession, _score: "Score", playlist_id: int, room_id: int, is_playlist: bool
    ) -> "ScoreAround | None":
        scores = (
            await session.exec(
                select(PlaylistBestScore).where(
                    PlaylistBestScore.playlist_id == playlist_id,
                    PlaylistBestScore.room_id == room_id,
                    ~User.is_restricted_query(col(PlaylistBestScore.user_id)),
                    col(PlaylistBestScore.score).has(col(Score.passed).is_(True)) if is_playlist else True,
                )
            )
        ).all()

        higher_scores = []
        lower_scores = []
        for score in scores:
            resp = await ScoreModel.transform(score.score, includes=ScoreModel.MULTIPLAYER_BASE_INCLUDES)
            if score.total_score > _score.total_score:
                higher_scores.append(resp)
            elif score.total_score < _score.total_score:
                lower_scores.append(resp)

        return ScoreAround(
            higher=MultiplayerScores(scores=higher_scores),
            lower=MultiplayerScores(scores=lower_scores),
        )

    @ondemand
    @staticmethod
    async def rank_country(
        session: AsyncSession,
        score: "Score",
    ) -> int | None:
        return (
            await get_score_position_by_id(
                session,
                score.beatmap_id,
                score.id,
                score.gamemode,
                score.user,
                type=LeaderboardType.COUNTRY,
                score_version=score.score_version,
            )
            or None
        )

    @ondemand
    @staticmethod
    async def rank_global(
        session: AsyncSession,
        score: "Score",
    ) -> int | None:
        return (
            await get_score_position_by_id(
                session,
                score.beatmap_id,
                score.id,
                mode=score.gamemode,
                user=score.user,
                score_version=score.score_version,
            )
            or None
        )

    @ondemand
    @staticmethod
    async def user(
        _session: AsyncSession,
        score: "Score",
        includes: list[str] | None = None,
    ) -> UserDict:
        return await UserModel.transform(score.user, ruleset=score.gamemode, includes=includes or [])

    @ondemand
    @staticmethod
    async def weight(
        session: AsyncSession,
        score: "Score",
    ) -> float | None:
        best_id = await get_best_id(session, score.id)
        if best_id:
            return calculate_pp_weight(best_id - 1)
        return None

    @ondemand
    @staticmethod
    async def legacy_total_score(
        _session: AsyncSession,
        score: "Score",
    ) -> int:
        return score.total_score if score.score_version == ScoreVersion.SV1 else 0

    @classmethod
    @lru_cache
    def generate_typeddict(cls, includes: tuple[str, ...] | None = None) -> type[TypedDict]:  # pyright: ignore[reportInvalidTypeForm]
        base = super().generate_typeddict(includes)
        fields = dict(base.__annotations__)
        fields["pp"] = float | None
        return TypedDict(base.__name__, fields)  # pyright: ignore[reportArgumentType]

    @field_validator("maximum_statistics", mode="before")
    @classmethod
    def validate_maximum_statistics(cls, v):
        if isinstance(v, dict):
            converted = {}
            for key, value in v.items():
                if isinstance(key, str):
                    try:
                        # 尝试将字符串转换为 HitResult 枚举
                        enum_key = HitResult(key)
                        converted[enum_key] = value
                    except ValueError:
                        # 如果转换失败，跳过这个键值对
                        continue
                else:
                    converted[key] = value
            return converted
        return v

    @field_serializer("maximum_statistics", when_used="json")
    def serialize_maximum_statistics(self, v):
        if isinstance(v, dict):
            serialized = {}
            for key, value in v.items():
                if hasattr(key, "value"):
                    # 如果是枚举，使用其值
                    serialized[key.value] = value
                else:
                    # 否则直接使用键
                    serialized[str(key)] = value
            return serialized
        return v

    @field_serializer("rank", when_used="json")
    def serialize_rank(self, v):
        if hasattr(v, "value"):
            return v.value
        return str(v)

    # optional
    # TODO: current_user_attributes


class Score(ScoreModel, table=True):
    __tablename__: str = "scores"
    __table_args__ = (
        Index("idx_score_user_mode_pinned", "user_id", "gamemode", "pinned_order", "id"),
        Index("idx_score_user_mode_pp", "user_id", "gamemode", "pp", "id"),
        Index("idx_score_user_mode_date", "user_id", "gamemode", "ended_at", "id"),
        Index("idx_score_mod_acronym", text("(CAST(JSON_EXTRACT(mods, '$[*].acronym') AS CHAR(16) ARRAY))")),
    )

    # ScoreStatistics
    n300: int = Field(exclude=True)
    n100: int = Field(exclude=True)
    n50: int = Field(exclude=True)
    nmiss: int = Field(exclude=True)
    ngeki: int = Field(exclude=True)
    nkatu: int = Field(exclude=True)
    nlarge_tick_miss: int | None = Field(default=None, exclude=True)
    nlarge_tick_hit: int | None = Field(default=None, exclude=True)
    nslider_tail_hit: int | None = Field(default=None, exclude=True)
    nsmall_tick_hit: int | None = Field(default=None, exclude=True)
    nsmall_tick_miss: int | None = Field(default=None, exclude=True)
    gamemode: GameMode = Field(index=True)
    pinned_order: int = Field(default=0, exclude=True)
    map_md5: str = Field(max_length=32, index=True, exclude=True)
    client_version: str = Field(default="", exclude=True, max_length=50)

    @field_validator("gamemode", mode="before")
    @classmethod
    def validate_gamemode(cls, v):
        if isinstance(v, str):
            try:
                return GameMode(v)
            except ValueError:
                # 如果转换失败，返回默认值
                return GameMode.OSU
        return v

    @field_serializer("gamemode", when_used="json")
    def serialize_gamemode(self, v):
        if hasattr(v, "value"):
            return v.value
        return str(v)

    # optional
    beatmap: Mapped[Beatmap] = Relationship()
    user: Mapped[User] = Relationship(sa_relationship_kwargs={"lazy": "joined"})
    best_score: Mapped[TotalScoreBestScore | None] = Relationship(
        back_populates="score",
        sa_relationship_kwargs={
            "cascade": "all, delete-orphan",
        },
    )
    ranked_score: Mapped[BestScore | None] = Relationship(
        back_populates="score",
        sa_relationship_kwargs={
            "cascade": "all, delete-orphan",
        },
    )
    playlist_item_score: Mapped[PlaylistBestScore | None] = Relationship(
        back_populates="score",
        sa_relationship_kwargs={
            "cascade": "all, delete-orphan",
        },
    )

    @classmethod
    def has_mods_query(cls, mods: list[str], *, use_including_mode: bool = False) -> ColumnElement[bool]:
        """Build a SQL predicate matching mod acronyms regardless of order or settings.

        Args:
            mods: Required acronyms. An empty list matches unmodded scores in exact mode.
            use_including_mode: Allow additional acronyms. An empty list then matches every score.

        Returns:
            A WHERE condition on scores.mods that requires all requested acronyms and,
            by default, excludes scores with any other acronyms.
        """
        # The API uses NM as the explicit no-mod filter, not a stored acronym.
        mods = [mod for mod in mods if mod != "NM"]
        if not mods:
            return true() if use_including_mode else func.json_length(cls.mods) == 0
        acronyms = func.json_extract(cls.mods, "$[*].acronym")
        requested = json.dumps(mods)
        contains = func.json_contains(acronyms, requested)
        if use_including_mode:
            return contains
        return and_(contains, func.json_contains(requested, acronyms))

    @property
    def score_version(self) -> ScoreVersion | None:
        return ScoreVersion.from_mods(mod_to_save(self.mods))

    def beats(self, best: "Score | TotalScoreBestScore | None") -> bool:
        if best is None:
            return True
        if self.total_score != best.total_score:
            return self.total_score > best.total_score
        best_id = best.id if isinstance(best, Score) else best.score_id
        return self.id < best_id

    def to_total_best(self) -> TotalScoreBestScore:
        return TotalScoreBestScore(
            user_id=self.user_id,
            beatmap_id=self.beatmap_id,
            gamemode=self.gamemode,
            score_id=self.id,
            total_score=self.total_score,
            rank=self.rank,
            mods=mod_to_save(self.mods),
        )

    def is_current(self, beatmap: Beatmap) -> bool:
        return beatmap.deleted_at is None and self.map_md5 == beatmap.checksum

    @classmethod
    def score_version_query(cls):
        return case(
            *((cls.has_mods_query([version], use_including_mode=True), version.value) for version in ScoreVersion),
            else_="",
        )

    @classmethod
    def leaderboard_mods_query(
        cls,
        mods: list[str] | None,
        use_including_mode: bool,
        score_version: ScoreVersion | None,
        legacy_only: bool | None = None,
    ) -> ColumnElement[bool]:
        """Select a version's entire board or filter its scores by additional acronyms."""
        if score_version is None:
            score_version = ScoreVersion.SV1 if legacy_only else ScoreVersion.from_mods(mods or [])
        if score_version:
            # A version marker selects a board. Only the remaining mods filter that board.
            if mods:
                mods = [mod for mod in mods if mod not in ScoreVersion] or None
            return cls.has_mods_query(
                [score_version, *(mods or [])], use_including_mode=mods is None or use_including_mode
            )
        if mods is None:
            return cls.score_version_query() == ""
        matches = cls.has_mods_query(mods, use_including_mode=use_including_mode)
        if use_including_mode:
            return and_(matches, cls.score_version_query() == "")
        return matches

    @property
    def is_perfect_combo(self) -> bool:
        return self.max_combo == self.beatmap.max_combo

    @property
    def replay_filename(self) -> str:
        return f"replays/{self.id}_{self.beatmap_id}_{self.user_id}_{self.type}_replay.osr"

    def get_display_score(self, mode: ScoringMode | None = None) -> int:
        """
        Get the display score for this score based on the scoring mode.

        Args:
            mode: The scoring mode to use. If None, uses the global setting.

        Returns:
            The display score in the requested scoring mode
        """
        if self.score_version is not None:
            return self.total_score
        return self.get_profile_score(mode)

    def get_profile_score(self, mode: ScoringMode | None = None) -> int:
        """Apply the profile's configured scoring mode to an eligible play."""
        if mode is None:
            mode = settings.scoring_mode

        return get_display_score(
            ruleset_id=int(self.gamemode),
            total_score=self.total_score,
            mode=mode,
            maximum_statistics=self.maximum_statistics,
        )

    async def to_resp(
        self, session: AsyncSession, api_version: int, includes: list[str] = []
    ) -> "ScoreDict | LegacyScoreResp":
        if api_version >= NEW_SCORE_FORMAT_VER:
            return await ScoreModel.transform(self, includes=includes)
        return await LegacyScoreResp.from_db(session, self)

    async def other_best(self, session: AsyncSession, *, same_mods: bool = False) -> "Score | None":
        """Find the next best processed play on this revision, even on maps without a leaderboard."""
        return (
            await session.exec(
                select(Score)
                .where(
                    Score.user_id == self.user_id,
                    Score.gamemode == self.gamemode,
                    Score.beatmap_id == self.beatmap_id,
                    Score.map_md5 == self.map_md5,
                    Score.id != self.id,
                    col(Score.processed).is_(True),
                    col(Score.passed).is_(True),
                    Score.has_mods_query(mod_to_save(self.mods)) if same_mods else Score.score_version_query() == "",
                )
                .order_by(col(Score.total_score).desc(), col(Score.id))
                .limit(1)
            )
        ).first()

    async def delete(
        self,
        session: AsyncSession,
        storage_service: StorageService,
        *,
        delete_replay: bool = True,
    ):
        data = self.to_score_data()

        best = await self.awaitable_attrs.best_score
        beatmap = await self.awaitable_attrs.beatmap
        current = self.is_current(beatmap)
        if self.processed and self.score_version is None:
            statistics = await session.get(UserStatistics, (self.user_id, self.gamemode))
            if statistics:
                statistics.total_score -= self.get_display_score()
                statistics.level_current = calculate_score_to_level(statistics.total_score)
                if current and self.passed and not best:
                    if self.max_combo == statistics.maximum_combo:
                        await statistics.update_maximum_combo(session, self.id)
                    if settings.enable_all_beatmap_pp and not (
                        beatmap.beatmap_status.has_leaderboard() or settings.enable_all_beatmap_leaderboard
                    ):
                        other = await self.other_best(session)
                        if self.beats(other):
                            statistics.replace_ranked_best(self, other)
        if best and current:
            replacement = await self.other_best(session, same_mods=True)
            await best.delete(session, replacement)
            await session.refresh(self)
        if await self.awaitable_attrs.ranked_score:
            assert self.ranked_score is not None
            await self.ranked_score.delete(session)
            await session.refresh(self)
        if await self.awaitable_attrs.playlist_item_score:
            await session.delete(self.playlist_item_score)

        if delete_replay:
            await storage_service.delete_file(self.replay_filename)
        await session.delete(self)

        hub.emit(ScoreDeletedEvent(score=data))

    def to_score_data(self) -> ScoreData:
        return ScoreData.from_score(self)


if TYPE_CHECKING:

    class MultiplayScoreDict(ScoreDict):
        pass
else:
    MultiplayScoreDict = ScoreModel.generate_typeddict(tuple(Score.MULTIPLAYER_BASE_INCLUDES))


class LegacyStatistics(BaseModel):
    count_300: int
    count_100: int
    count_50: int
    count_miss: int
    count_geki: int | None = None
    count_katu: int | None = None


class LegacyScoreResp(UTCBaseModel):
    id: int
    best_id: int
    user_id: int
    accuracy: float
    mods: list[str]  # acronym
    score: int
    max_combo: int
    perfect: bool = False
    statistics: LegacyStatistics
    passed: bool
    pp: float
    rank: Rank
    created_at: datetime
    mode: GameMode
    mode_int: int
    replay: bool

    @classmethod
    async def from_db(cls, session: AsyncSession, score: "Score") -> "LegacyScoreResp":
        await score.awaitable_attrs.beatmap
        return cls(
            accuracy=score.accuracy,
            best_id=await get_best_id(session, score.id) or 0,
            created_at=score.started_at,
            id=score.id,
            max_combo=score.max_combo,
            mode=score.gamemode,
            mode_int=int(score.gamemode),
            mods=[m["acronym"] for m in score.mods],
            passed=score.passed,
            pp=score.pp,
            rank=score.rank,
            replay=score.has_replay,
            score=score.total_score,
            statistics=LegacyStatistics(
                count_300=score.n300,
                count_100=score.n100,
                count_50=score.n50,
                count_miss=score.nmiss,
                count_geki=score.ngeki or 0,
                count_katu=score.nkatu or 0,
            ),
            user_id=score.user_id,
            perfect=score.is_perfect_combo,
        )


class MultiplayerScores(RespWithCursor):
    scores: list[MultiplayScoreDict] = Field(default_factory=list)  # pyright: ignore[reportInvalidTypeForm]
    params: dict[str, Any] = Field(default_factory=dict)


class ScoreAround(SQLModel):
    higher: MultiplayerScores | None = None
    lower: MultiplayerScores | None = None


async def get_best_id(session: AsyncSession, score_id: int) -> int | None:
    """Get the best score ID associated with a given score ID.

    Args:
        session: The database session to use for the query.
        score_id: The ID of the score for which to find the best score ID.

    Returns:
        The best score ID if found, otherwise None.
    """
    rownum = (
        func.row_number()
        .over(partition_by=(col(BestScore.user_id), col(BestScore.gamemode)), order_by=col(BestScore.pp).desc())
        .label("rn")
    )
    subq = select(BestScore, rownum).subquery()
    stmt = select(subq.c.rn).where(subq.c.score_id == score_id)
    result = await session.exec(stmt)
    return result.one_or_none()


async def _ranked_scores(
    type: LeaderboardType,
    beatmap: int,
    mode: GameMode,
    mods: list[str] | None = None,
    user: User | None = None,
    use_including_mode: bool = False,
    score_version: ScoreVersion | None = None,
    legacy_only: bool | None = None,
) -> Subquery | None:
    """Rank each player's best matching score, breaking ties by the earliest score ID."""
    mode = mode.to_special_mode(mods or [])
    wheres: list[ColumnElement[bool]] = [
        col(TotalScoreBestScore.beatmap_id) == beatmap,
        col(TotalScoreBestScore.gamemode) == mode,
        ~User.is_restricted_query(col(TotalScoreBestScore.user_id)),
        col(TotalScoreBestScore.score).has(
            Score.leaderboard_mods_query(mods, use_including_mode, score_version, legacy_only)
        ),
    ]

    if type == LeaderboardType.FRIENDS:
        if user and user.is_supporter:
            friends = select(DBRelationship.target_id).where(
                DBRelationship.type == RelationshipType.FOLLOW,
                DBRelationship.user_id == user.id,
            )
            wheres.append((col(TotalScoreBestScore.user_id) == user.id) | col(TotalScoreBestScore.user_id).in_(friends))
        else:
            return None
    elif type == LeaderboardType.COUNTRY:
        if user and user.is_supporter:
            wheres.append(col(TotalScoreBestScore.user).has(col(User.country_code) == user.country_code))
        else:
            return None
    elif type == LeaderboardType.TEAM:
        team_membership = await user.awaitable_attrs.team_membership if user else None
        if not team_membership:
            return None
        wheres.append(
            col(TotalScoreBestScore.user_id).in_(
                select(TeamMember.user_id).where(TeamMember.team_id == team_membership.team_id)
            )
        )

    personal_rank = func.row_number().over(
        partition_by=col(TotalScoreBestScore.user_id),
        order_by=(col(TotalScoreBestScore.total_score).desc(), col(TotalScoreBestScore.score_id)),
    )
    matches = (
        select(
            TotalScoreBestScore.score_id,
            TotalScoreBestScore.user_id,
            TotalScoreBestScore.total_score,
            personal_rank.label("personal_rank"),
        )
        .where(*wheres)
        .subquery()
    )
    return (
        select(
            matches.c.score_id,
            matches.c.user_id,
            func.row_number().over(order_by=(matches.c.total_score.desc(), matches.c.score_id)).label("position"),
            func.count().over().label("score_count"),
        )
        .where(matches.c.personal_rank == 1)
        .subquery()
    )


async def get_leaderboard(
    session: AsyncSession,
    beatmap: int,
    mode: GameMode,
    type: LeaderboardType = LeaderboardType.GLOBAL,
    mods: list[str] | None = None,
    user: User | None = None,
    limit: int = 50,
    use_including_mode: bool = False,
    score_version: ScoreVersion | None = None,
    legacy_only: bool | None = None,
) -> tuple[list[Score], Score | None, int, int]:
    """Get a beatmap leaderboard with one best matching score per player.

    Args:
        session: Database session used for the query.
        beatmap: Beatmap ID.
        mode: Game mode, adjusted for Relax or Autopilot when enabled.
        type: Global, friends, country, or team leaderboard.
        mods: Mod acronyms. SV1 and SV2 select a board when no higher-priority option applies.
        user: Current player, also used to determine the friends, country, or team scope.
        limit: Maximum number of scores in the top list.
        use_including_mode: Allow additional mods within the selected board.
        score_version: Explicit scoring version, overriding legacy_only and version mods.
        legacy_only: Select SV1 when true and score_version is omitted.

    Returns:
        The top scores, the current player's best matching score and one-based position,
        and the number of distinct players before applying the limit. The personal result
        is returned even outside the top list, or as None and zero if the player is absent.
    """
    ranked = await _ranked_scores(type, beatmap, mode, mods, user, use_including_mode, score_version, legacy_only)
    if ranked is None:
        return [], None, 0, 0

    visible = ranked.c.position <= limit
    if user:
        visible |= ranked.c.user_id == user.id
    query = (
        select(Score, ranked.c.position, ranked.c.score_count)
        .join(ranked, ranked.c.score_id == Score.id)
        .where(visible)
        .options(selectinload(Score.beatmap))
        .order_by(ranked.c.position)
    )
    scores = []
    user_score = None
    user_position = count = 0
    for score, position, count in await session.exec(query):
        if position <= limit:
            scores.append(score)
        if user and score.user_id == user.id:
            user_score = score
            user_position = position
    return scores, user_score, user_position, count


async def get_score_position_by_user(
    session: AsyncSession,
    beatmap: int,
    user: User,
    mode: GameMode,
    type: LeaderboardType = LeaderboardType.GLOBAL,
    mods: list[str] | None = None,
    use_including_mode: bool = False,
    score_version: ScoreVersion | None = None,
    legacy_only: bool | None = None,
) -> int:
    """Get a player's position on the filtered beatmap leaderboard.

    Args:
        session: Database session used for the query.
        beatmap: Beatmap ID.
        user: Player to locate and the reference for friends, country, or team scope.
        mode: Game mode.
        type: Global, friends, country, or team leaderboard.
        mods: Mod acronyms, optionally including an SV1 or SV2 version marker.
        use_including_mode: Allow additional mods within the selected board.
        score_version: Explicit scoring version, overriding legacy_only and version mods.
        legacy_only: Select SV1 when true and score_version is omitted.

    Returns:
        The one-based position of the player's best matching score, or zero if absent.
    """
    ranked = await _ranked_scores(type, beatmap, mode, mods, user, use_including_mode, score_version, legacy_only)
    if ranked is None:
        return 0
    stmt = select(ranked.c.position).where(ranked.c.user_id == user.id)
    return (await session.exec(stmt)).one_or_none() or 0


async def get_score_position_by_id(
    session: AsyncSession,
    beatmap: int,
    score_id: int,
    mode: GameMode,
    user: User | None = None,
    type: LeaderboardType = LeaderboardType.GLOBAL,
    mods: list[str] | None = None,
    use_including_mode: bool = False,
    score_version: ScoreVersion | None = None,
    legacy_only: bool | None = None,
) -> int:
    """Get a score's position on the filtered beatmap leaderboard.

    Args:
        session: Database session used for the query.
        beatmap: Beatmap ID.
        score_id: ID of the score to locate.
        mode: Game mode.
        user: Current player used to determine the friends, country, or team scope.
        type: Global, friends, country, or team leaderboard.
        mods: Mod acronyms, optionally including an SV1 or SV2 version marker.
        use_including_mode: Allow additional mods within the selected board.
        score_version: Explicit scoring version, overriding legacy_only and version mods.
        legacy_only: Select SV1 when true and score_version is omitted.

    Returns:
        The one-based position, or zero if the score is absent or another matching
        score from the same player ranks higher. Ties favor the lower score ID.
    """
    ranked = await _ranked_scores(type, beatmap, mode, mods, user, use_including_mode, score_version, legacy_only)
    if ranked is None:
        return 0
    stmt = select(ranked.c.position).where(ranked.c.score_id == score_id)
    return (await session.exec(stmt)).one_or_none() or 0


async def get_user_best_score_in_beatmap(
    session: AsyncSession,
    beatmap: int,
    user: int,
    mode: GameMode | None = None,
    score_version: ScoreVersion | None = None,
    exclude_id: int | None = None,
) -> TotalScoreBestScore | None:
    """Get the user's best score on one version's board.

    Args:
        session: The database session to use for the query.
        beatmap: The ID of the beatmap for which to retrieve the best score.
        user: The ID of the user for whom to retrieve the best score.
        mode: The game mode for which to retrieve the best score. If None, retrieves the best score across all modes.
        score_version: Board to query, defaulting to standard scoring.
        exclude_id: Score being removed from the board.

    Returns:
        The user's best score for the specified beatmap and mode, or None if not found.
    """
    return (
        await session.exec(
            select(TotalScoreBestScore)
            .where(
                TotalScoreBestScore.gamemode == mode if mode is not None else true(),
                TotalScoreBestScore.beatmap_id == beatmap,
                TotalScoreBestScore.user_id == user,
                col(TotalScoreBestScore.score).has(Score.leaderboard_mods_query(None, False, score_version)),
                TotalScoreBestScore.score_id != exclude_id if exclude_id is not None else true(),
            )
            .order_by(col(TotalScoreBestScore.total_score).desc(), col(TotalScoreBestScore.score_id))
            .limit(1)
        )
    ).first()


async def get_user_best_score_with_mod_in_beatmap(
    session: AsyncSession,
    beatmap: int,
    user: int,
    mod: list[str],
    mode: GameMode | None = None,
) -> TotalScoreBestScore | None:
    """Get the user's best score for a specific beatmap, mode, and mod.

    Args:
        session: The database session to use for the query.
        beatmap: The ID of the beatmap for which to retrieve the best score.
        user: The ID of the user for whom to retrieve the best score.
        mod: The list of mods to filter the best score by.
        mode: The game mode for which to retrieve the best score. If None, retrieves the best score across all modes.

    Returns:
        The user's best score for the specified beatmap, mode, and mod, or None if not found.
    """
    return (
        await session.exec(
            select(TotalScoreBestScore)
            .where(
                TotalScoreBestScore.gamemode == mode if mode is not None else True,
                TotalScoreBestScore.beatmap_id == beatmap,
                TotalScoreBestScore.user_id == user,
                col(TotalScoreBestScore.score).has(Score.has_mods_query(mod)),
            )
            .order_by(col(TotalScoreBestScore.total_score).desc(), col(TotalScoreBestScore.score_id))
            .limit(1)
        )
    ).first()


def _user_first_scores(user_id: int, mode: GameMode):
    other = aliased(TotalScoreBestScore)
    other_score = aliased(Score)
    higher = (
        select(1)
        .select_from(other)
        .join(other_score, col(other_score.id) == other.score_id)
        .where(
            other.beatmap_id == TotalScoreBestScore.beatmap_id,
            other.gamemode == TotalScoreBestScore.gamemode,
            other_score.score_version_query() == Score.score_version_query(),
            ~User.is_restricted_query(col(other.user_id)),
            (col(other.total_score) > TotalScoreBestScore.total_score)
            | (
                (col(other.total_score) == TotalScoreBestScore.total_score)
                & (col(other.score_id) < TotalScoreBestScore.score_id)
            ),
        )
    )
    return (
        select(TotalScoreBestScore)
        .join(Score, col(Score.id) == TotalScoreBestScore.score_id)
        .where(
            TotalScoreBestScore.user_id == user_id,
            TotalScoreBestScore.gamemode == mode,
            ~User.is_restricted_query(col(TotalScoreBestScore.user_id)),
            ~exists(higher),
        )
    )


async def get_user_first_scores(
    session: AsyncSession,
    user_id: int,
    mode: GameMode,
    limit: int = 5,
    offset: int = 0,
    cursor_id: int | None = None,
) -> list[TotalScoreBestScore]:
    """Get the user's first scores for a specific mode.

    Args:
        session: The database session to use for the query.
        user_id: The ID of the user for whom to retrieve the first scores.
        mode: The game mode for which to retrieve the first scores.
        limit: The maximum number of scores to return.
        offset: The number of scores to skip before starting to return results.
        cursor_id: The ID of the score to use as a cursor for pagination. If provided, only scores with IDs less than this value will be returned.

    Returns:
        A list of the user's first scores for the specified mode, ordered by score ID in descending order.
    """  # noqa: E501
    query = _user_first_scores(user_id, mode)
    if cursor_id:
        query = query.where(TotalScoreBestScore.score_id < cursor_id)

    query = query.order_by(col(TotalScoreBestScore.score_id).desc()).limit(limit).offset(offset)

    result = await session.exec(query)
    return list(result.all())


async def get_user_first_score_count(session: AsyncSession, user_id: int, mode: GameMode) -> int:
    """Get the count of the user's first scores for a specific mode.

    Args:
        session: The database session to use for the query.
        user_id: The ID of the user for whom to retrieve the first score count.
        mode: The game mode for which to retrieve the first score count.

    Returns:
        The count of the user's first scores for the specified mode.
    """
    query = select(func.count()).select_from(_user_first_scores(user_id, mode).subquery())
    return (await session.exec(query)).one()


async def get_user_best_pp_in_beatmap(
    session: AsyncSession,
    beatmap: int,
    user: int,
    mode: GameMode,
) -> BestScore | None:
    """Get the user's best score for a specific beatmap and mode.

    Args:
        session: The database session to use for the query.
        beatmap: The ID of the beatmap for which to retrieve the best score.
        user: The ID of the user for whom to retrieve the best score.
        mode: The game mode for which to retrieve the best score.

    Returns:
        The user's best score for the specified beatmap and mode, or None if not found.
    """
    return (
        await session.exec(
            select(BestScore).where(
                BestScore.beatmap_id == beatmap,
                BestScore.user_id == user,
                BestScore.gamemode == mode,
            )
        )
    ).first()


def build_best_scores(
    user_id: int, gamemode: GameMode, scores: Sequence[Score], *, legacy: bool = False
) -> list[BestScore]:
    """Choose one eligible PP best per beatmap using the stored performance values."""
    best_per_map: dict[int, BestScore] = {}
    for score in scores:
        if not score.processed or not score.passed or not score.pp or score.pp <= 0:
            continue
        beatmap = score.beatmap
        if beatmap is None or not score.is_current(beatmap):
            continue
        if not (beatmap.beatmap_status.has_pp() or settings.enable_all_beatmap_pp):
            continue
        if not mods_can_get_pp(int(gamemode), score.mods, legacy=legacy):
            continue
        best = best_per_map.get(score.beatmap_id)
        if best is None or score.pp > best.pp or (score.pp == best.pp and score.id < best.score_id):
            best_per_map[score.beatmap_id] = BestScore(
                user_id=user_id,
                beatmap_id=score.beatmap_id,
                acc=score.accuracy,
                score_id=score.id,
                pp=score.pp,
                gamemode=gamemode,
            )
    return list(best_per_map.values())


async def calculate_user_pp(session: AsyncSession, user_id: int, mode: GameMode) -> tuple[float, float]:
    """Calculate the user's total performance points (PP) and accuracy for a specific mode.

    Args:
        session: The database session to use for the query.
        user_id: The ID of the user for whom to calculate PP and accuracy.
        mode: The game mode for which to calculate PP and accuracy.

    Returns:
        A tuple containing the total PP and accuracy for the user in the specified mode.
    """
    return aggregate_user_pp(await get_user_best_pp(session, user_id, mode))


def aggregate_user_pp(bps: Sequence[BestScore]) -> tuple[float, float]:
    """Weight the user's PP bests in descending PP order."""
    pp_sum = 0.0
    acc_sum = 0.0
    for i, s in enumerate(bps):
        pp_sum += calculate_weighted_pp(s.pp, i)
        acc_sum += calculate_weighted_acc(s.acc, i)
    if len(bps):
        # https://github.com/ppy/osu-queue-score-statistics/blob/c538ae/osu.Server.Queues.ScoreStatisticsProcessor/Helpers/UserTotalPerformanceAggregateHelper.cs#L41-L45
        acc_sum *= 100 / (20 * (1 - math.pow(0.95, len(bps))))
    acc_sum = clamp(acc_sum, 0.0, 100.0)
    return pp_sum, acc_sum


def user_best_pp_query(user: int, mode: GameMode, limit: int = 1000):
    return (
        select(BestScore)
        .where(BestScore.user_id == user, BestScore.gamemode == mode)
        .order_by(col(BestScore.pp).desc(), col(BestScore.score_id))
        .limit(limit)
    )


async def get_user_best_pp(
    session: AsyncSession,
    user: int,
    mode: GameMode,
    limit: int = 1000,
) -> Sequence[BestScore]:
    """Get the user's best scores for a specific mode.

    Args:
        session: The database session to use for the query.
        user: The ID of the user for whom to retrieve the best scores.
        mode: The game mode for which to retrieve the best scores.
        limit: The maximum number of scores to return.

    Returns:
        A list of the user's best scores for the specified mode, ordered by PP in descending order.
    """
    return (await session.exec(user_best_pp_query(user, mode, limit))).all()


def get_play_length(score: "Score", beatmap_length: int):
    """Calculate the effective play length of a score, considering mods and actual play time.

    Args:
        score: The score for which to calculate the play length.
        beatmap_length: The original length of the beatmap in seconds.

    Returns:
        The effective play length of the score in seconds.

    Reference:
        - https://github.com/ppy/osu-queue-score-statistics/blob/master/osu.Server.Queues.ScoreStatisticsProcessor/Helpers/PlayValidityHelper.cs
    """
    speed_rate = get_speed_rate(score.mods)
    length = beatmap_length / speed_rate
    return int(min(length, (score.ended_at - score.started_at).total_seconds()))


def calculate_playtime(score: "Score", beatmap_length: int) -> tuple[int, bool]:
    """Calculate the playtime of a score and determine if it is valid.

    Args:
        score: The score for which to calculate the playtime.
        beatmap_length: The original length of the beatmap in seconds.

    Returns:
        A tuple containing the effective play length of the score in seconds and a boolean indicating if the score is considered valid.

    Reference:
        - https://github.com/ppy/osu-queue-score-statistics/blob/master/osu.Server.Queues.ScoreStatisticsProcessor/Helpers/PlayValidityHelper.cs
    """  # noqa: E501
    total_length = get_play_length(score, beatmap_length)
    total_obj_hited = (
        score.n300
        + score.n100
        + score.n50
        + score.ngeki
        + score.nkatu
        + (score.nlarge_tick_hit or 0)
        + (score.nlarge_tick_miss or 0)
        + (score.nslider_tail_hit or 0)
        + (score.nsmall_tick_hit or 0)
    )
    total_obj = 0
    for statistics, count in score.maximum_statistics.items() if score.maximum_statistics else {}:
        if not isinstance(statistics, HitResult):
            statistics = HitResult(statistics)
        if statistics.is_scorable():
            total_obj += count

    return total_length, score.passed or (
        total_length > 8 and score.total_score >= 5000 and total_obj_hited >= min(0.1 * total_obj, 20)
    )


def calculate_total_score(score: Score, beatmap: Beatmap, submission: SoloScoreSubmissionInfo | None = None) -> int:
    """Apply the ruleset multiplier and preserve valid per-hit or final-rounding differences."""
    version = score.score_version
    if version and (score.type == "stable" or (submission is None and version == ScoreVersion.SV1)):
        # The original hit sequence and spinner bonuses are unavailable during a rebuild.
        return score.total_score
    try:
        multiplier = get_mod_multiplier_calculator(score, beatmap, score.client_version).calculate()
    except NotImplementedError:
        multiplier = 1.0
    raw = score.total_score_without_mods
    if version is None or multiplier == 1:
        return round(raw * multiplier)

    if version == ScoreVersion.SV1 and submission is not None:
        # Only the combo portion is multiplied. Each hit truncates its own combo bonus.
        # A large tick can be a slider tick (10) or a head/repeat (30).
        hits = score.n300 + score.n100 + score.n50
        base = 300 * score.n300 + 100 * score.n100 + 50 * score.n50
        base += 30 * ((score.nslider_tail_hit or 0) + (score.nsmall_tick_hit or 0))
        base += 100 * submission.statistics.get(HitResult.SMALL_BONUS, 0)
        base += 1100 * submission.statistics.get(HitResult.LARGE_BONUS, 0)
        ticks = score.nlarge_tick_hit or 0
        fixed_min = base + 10 * ticks
        if raw < fixed_min:
            raise RequestError(ErrorType.INVALID_REQUEST, {"field": "total_score_without_mods"})
        fixed_max = min(raw, base + 30 * ticks)
        low, high = sorted(fixed + (raw - fixed) * multiplier for fixed in (fixed_min, fixed_max))
        if max(fixed_min, math.floor(low) - hits) <= score.total_score <= math.ceil(high):
            return score.total_score
        raise RequestError(ErrorType.INVALID_REQUEST, {"field": "total_score"})

    # SV2 rounds the raw and modded totals separately. The original float is within
    # half a point of the raw integer, with ties rounded to even.
    if not multiplier or not raw:
        return 0
    lower, upper = raw - 0.5, raw + 0.5
    if raw % 2:
        lower = math.nextafter(lower, raw)
        upper = math.nextafter(upper, raw)
    low, high = round(lower * multiplier), round(upper * multiplier)
    if low <= score.total_score <= high:
        return score.total_score
    return round(raw * multiplier)


async def process_score(
    user: User,
    beatmap: Beatmap,
    score_token: ScoreToken,
    info: SoloScoreSubmissionInfo,
    session: AsyncSession,
) -> Score:
    """Process a score submission and create a new Score record in the database.

    Args:
        user: The user who submitted the score.
        beatmap: The beatmap associated with the score submission.
        score_token: The token associated with the score submission, containing metadata about the submission.
        info: An object containing detailed information about the score submission, such as accuracy, mods, and statistics.
        session: The database session to use for creating the Score record.

    Returns:
        The newly created Score record representing the submitted score.
    """  # noqa: E501
    gamemode = GameMode.from_int(info.ruleset_id).to_special_mode(info.mods)
    beatmap_id = score_token.beatmap_id
    ranked = beatmap.beatmap_status.has_pp() or settings.enable_all_beatmap_pp

    score = Score(
        accuracy=info.accuracy,
        max_combo=info.max_combo,
        mods=info.mods,
        passed=info.passed,
        rank=info.rank,
        total_score=info.total_score,
        total_score_without_mods=info.total_score_without_mods,
        beatmap_id=beatmap_id,
        ended_at=utcnow(),
        gamemode=gamemode,
        started_at=score_token.created_at,
        user_id=user.id,
        preserve=info.passed,
        map_md5=beatmap.checksum,
        has_replay=False,
        type="lazer",
        n300=info.statistics.get(HitResult.GREAT, 0),
        n100=info.statistics.get(HitResult.OK, 0),
        n50=info.statistics.get(HitResult.MEH, 0),
        nmiss=info.statistics.get(HitResult.MISS, 0),
        ngeki=info.statistics.get(HitResult.PERFECT, 0),
        nkatu=info.statistics.get(HitResult.GOOD, 0),
        nlarge_tick_miss=info.statistics.get(HitResult.LARGE_TICK_MISS, 0),
        nsmall_tick_hit=info.statistics.get(HitResult.SMALL_TICK_HIT, 0),
        nlarge_tick_hit=info.statistics.get(HitResult.LARGE_TICK_HIT, 0),
        nslider_tail_hit=info.statistics.get(HitResult.SLIDER_TAIL_HIT, 0),
        nsmall_tick_miss=info.statistics.get(HitResult.SMALL_TICK_MISS, 0),
        playlist_item_id=score_token.playlist_item_id,
        room_id=score_token.room_id,
        maximum_statistics=info.maximum_statistics,
        processed=False,
        ranked=ranked,
        client_version=score_token.client_version,
    )

    if score.score_version is not None:
        score.ranked = False
    score.total_score = calculate_total_score(score, beatmap, info)

    try:
        score.accuracy = calculate_accuracy(score)
        score.rank = calculate_rank(score)
    except NotImplementedError:
        pass

    logger.info(
        "Creating score for user {user_id} | beatmap={beatmap_id} ruleset={ruleset} passed={passed} total={total}",
        user_id=user.id,
        beatmap_id=beatmap_id,
        ruleset=gamemode,
        passed=info.passed,
        total=score.total_score,
    )

    session.add(score)
    logger.debug(
        "Score staged for commit | token={token} mods={mods} total_hits={hits}",
        token=score_token.id,
        mods=info.mods,
        hits=sum(info.statistics.values()) if info.statistics else 0,
    )
    await session.flush()
    return score


async def _process_score_pp(score: "Score", session: AsyncSession, redis: Redis, fetcher: "Fetcher"):
    if score.pp != 0:
        logger.debug(
            "Skipping PP calculation for score {score_id} | already set {pp:.2f}",
            score_id=score.id,
            pp=score.pp,
        )
        return
    can_get_pp = score.passed and score.ranked and mods_can_get_pp(int(score.gamemode), score.mods)
    if not can_get_pp:
        logger.debug(
            "Skipping PP calculation for score {score_id} | passed={passed} ranked={ranked} mods={mods}",
            score_id=score.id,
            passed=score.passed,
            ranked=score.ranked,
            mods=score.mods,
        )
        return
    pp, successed = await pre_fetch_and_calculate_pp(score, session, redis, fetcher)
    if not successed:
        raise RuntimeError(f"Could not fetch beatmap data to calculate PP for score {score.id}")
    score.pp = pp
    logger.info("Calculated PP for score {score_id} | pp={pp:.2f}", score_id=score.id, pp=pp)
    user_id = score.user_id
    beatmap_id = score.beatmap_id
    previous_pp_best = await get_user_best_pp_in_beatmap(session, beatmap_id, user_id, score.gamemode)
    if previous_pp_best is None or score.pp > previous_pp_best.pp:
        best_score = BestScore(
            user_id=user_id,
            score_id=score.id,
            beatmap_id=beatmap_id,
            gamemode=score.gamemode,
            pp=score.pp,
            acc=score.accuracy,
        )
        session.add(best_score)
        await session.delete(previous_pp_best) if previous_pp_best else None
        logger.info(
            "Updated PP best for user {user_id} | score_id={score_id} pp={pp:.2f}",
            user_id=user_id,
            score_id=score.id,
            pp=score.pp,
        )


async def _previous_leader(score: Score, session: AsyncSession) -> User | None:
    # Read the published winner before replacing the player's mod-specific best.
    return (
        await session.exec(
            select(User)
            .join(TotalScoreBestScore, col(TotalScoreBestScore.user_id) == User.id)
            .where(
                TotalScoreBestScore.beatmap_id == score.beatmap_id,
                TotalScoreBestScore.gamemode == score.gamemode,
                col(TotalScoreBestScore.score).has(Score.leaderboard_mods_query(None, False, score.score_version)),
                ~User.is_restricted_query(col(TotalScoreBestScore.user_id)),
            )
            .order_by(col(TotalScoreBestScore.total_score).desc(), col(TotalScoreBestScore.score_id))
            .limit(1)
        )
    ).first()


async def _process_score_events(score: "Score", session: AsyncSession, displaced_user: User | None):
    total_users = (await session.exec(select(func.count()).select_from(User))).one()
    rank_global = await get_score_position_by_id(
        session, score.beatmap_id, score.id, mode=score.gamemode, user=score.user, score_version=score.score_version
    )

    if not rank_global or total_users == 0:
        logger.debug(
            "Skipping event creation for score {score_id} | rank_global={rank_global} total_users={total_users}",
            score_id=score.id,
            rank_global=rank_global,
            total_users=total_users,
        )
        return
    logger.debug(
        "Processing events for score {score_id} | rank_global={rank_global} total_users={total_users}",
        score_id=score.id,
        rank_global=rank_global,
        total_users=total_users,
    )
    if rank_global <= min(math.ceil(float(total_users) * 0.01), 50):
        rank_event = Event(
            created_at=utcnow(),
            type=EventType.RANK,
            user_id=score.user_id,
            user=score.user,
        )
        rank_event.event_payload = {
            "scorerank": score.rank.value,
            "rank": rank_global,
            "mode": score.gamemode.readable(),
            "beatmap": {
                "title": (
                    f"{score.beatmap.beatmapset.artist} - {score.beatmap.beatmapset.title} [{score.beatmap.version}]"
                ),
                "url": score.beatmap.url.replace("https://osu.ppy.sh/", settings.web_url),
            },
            "user": {
                "username": score.user.username,
                "url": settings.web_url + "users/" + str(score.user.id),
            },
        }
        session.add(rank_event)
        logger.info(
            "Registered rank event for user {user_id} | score_id={score_id} rank={rank}",
            user_id=score.user_id,
            score_id=score.id,
            rank=rank_global,
        )
    if rank_global == 1 and displaced_user and displaced_user.id != score.user_id:
        rank_lost_event = Event(
            created_at=utcnow(),
            type=EventType.RANK_LOST,
            user_id=displaced_user.id,
        )
        rank_lost_event.event_payload = {
            "mode": score.gamemode.readable(),
            "beatmap": {
                "title": (
                    f"{score.beatmap.beatmapset.artist} - {score.beatmap.beatmapset.title} [{score.beatmap.version}]"
                ),
                "url": score.beatmap.url.replace("https://osu.ppy.sh/", settings.web_url),
            },
            "user": {
                "username": displaced_user.username,
                "url": settings.web_url + "users/" + str(displaced_user.id),
            },
        }
        session.add(rank_lost_event)
        logger.info(
            "Registered rank lost event | displaced_user={user_id} new_score_id={score_id}",
            user_id=displaced_user.id,
            score_id=score.id,
        )
    logger.debug(
        "Event processing committed for score {score_id}",
        score_id=score.id,
    )


def build_total_score_best_scores(scores: Sequence[Score]) -> list[TotalScoreBestScore]:
    best: dict[tuple[int, int, GameMode, tuple[str, ...]], TotalScoreBestScore] = {}
    for score in scores:
        beatmap = score.beatmap
        if not score.passed or not score.processed or beatmap is None or not score.is_current(beatmap):
            continue
        if not (beatmap.beatmap_status.has_leaderboard() or settings.enable_all_beatmap_leaderboard):
            continue
        key = (score.user_id, score.beatmap_id, score.gamemode, tuple(mod_to_save(score.mods)))
        if score.beats(best.get(key)):
            best[key] = score.to_total_best()
    return list(best.values())


def rebuild_ranked_score_statistics(
    statistics: UserStatistics, scores: Sequence[Score], *, include_versioned: bool = False
) -> None:
    """Rebuild only ranked aggregates from current processed plays."""
    statistics.ranked_score = statistics.maximum_combo = 0
    statistics.grade_ss = statistics.grade_ssh = statistics.grade_s = statistics.grade_sh = statistics.grade_a = 0
    best: dict[int, Score] = {}
    for score in scores:
        if not score.processed or (not include_versioned and score.score_version is not None):
            continue
        beatmap = score.beatmap
        if not score.passed or not score.is_current(beatmap):
            continue
        if not (beatmap.beatmap_status.ranked() or settings.enable_all_beatmap_pp):
            continue
        statistics.maximum_combo = max(statistics.maximum_combo, score.max_combo)
        previous = best.get(score.beatmap_id)
        if score.beats(previous):
            best[score.beatmap_id] = score
            statistics.replace_ranked_best(previous, score)


def rebuild_score_statistics(
    statistics: UserStatistics, scores: Sequence[Score], *, include_versioned: bool = False
) -> None:
    """Rebuild score aggregates from processed plays without changing play counts or PP."""
    statistics.total_score = sum(
        score.get_profile_score()
        for score in scores
        if score.processed and (include_versioned or score.score_version is None)
    )
    rebuild_ranked_score_statistics(statistics, scores, include_versioned=include_versioned)
    statistics.level_current = calculate_score_to_level(statistics.total_score)


async def _process_statistics(
    session: AsyncSession,
    user: User,
    score: "Score",
    beatmap_length: int,
    beatmap_status: BeatmapRankStatus,
) -> User | None:
    version = score.score_version
    current = score.is_current(score.beatmap)
    has_pp = beatmap_status.has_pp() or settings.enable_all_beatmap_pp
    ranked = beatmap_status.ranked() or settings.enable_all_beatmap_pp
    has_leaderboard = beatmap_status.has_leaderboard() or settings.enable_all_beatmap_leaderboard
    previous_leader = None

    add_to_db = False
    played_on = score.ended_at.date()
    mouthly_playcount = (
        await session.exec(
            select(MonthlyPlaycounts).where(
                MonthlyPlaycounts.user_id == user.id,
                MonthlyPlaycounts.year == played_on.year,
                MonthlyPlaycounts.month == played_on.month,
            )
        )
    ).first()
    if mouthly_playcount is None:
        mouthly_playcount = MonthlyPlaycounts(user_id=user.id, year=played_on.year, month=played_on.month)
        add_to_db = True
    statistics = None
    for i in await user.awaitable_attrs.statistics:
        if i.mode == score.gamemode.value:
            statistics = i
            break
    if statistics is None:
        raise ValueError(f"User {user.id} does not have statistics for mode {score.gamemode.value}")

    if version is None:
        statistics.total_score += score.get_display_score()
        statistics.level_current = calculate_score_to_level(statistics.total_score)
        if current and score.passed and ranked:
            statistics.maximum_combo = max(statistics.maximum_combo, score.max_combo)
            if not has_leaderboard:
                previous = await score.other_best(session)
                if score.beats(previous):
                    statistics.replace_ranked_best(previous, score)

    if current and score.passed and has_leaderboard:
        mod_for_save = mod_to_save(score.mods)
        mod_best = await get_user_best_score_with_mod_in_beatmap(
            session, score.beatmap_id, user.id, mod_for_save, score.gamemode
        )
        if score.beats(mod_best):
            board_best = await get_user_best_score_in_beatmap(
                session, score.beatmap_id, user.id, score.gamemode, version
            )
            if score.beats(board_best):
                previous_leader = await _previous_leader(score, session)
                if version is None and ranked:
                    statistics.replace_ranked_best(board_best.score if board_best else None, score)
            if mod_best:
                await session.delete(mod_best)
            session.add(score.to_total_best())

    playtime, is_valid = calculate_playtime(score, beatmap_length)
    if is_valid:
        statistics.play_count += 1
        mouthly_playcount.count += 1
        statistics.play_time += playtime

        await _process_beatmap_playcount(session, score.beatmap_id, user.id)

        logger.debug(
            "Recorded playtime {playtime}s for score {score_id} (user {user_id})",
            playtime=playtime,
            score_id=score.id,
            user_id=user.id,
        )
    else:
        logger.debug(
            "Playtime {playtime}s for score {score_id} did not meet validity checks",
            playtime=playtime,
            score_id=score.id,
        )
    nlarge_tick_miss = score.nlarge_tick_miss or 0
    nsmall_tick_hit = score.nsmall_tick_hit or 0
    nlarge_tick_hit = score.nlarge_tick_hit or 0
    statistics.count_100 += score.n100 + score.nkatu
    statistics.count_300 += score.n300 + score.ngeki
    statistics.count_50 += score.n50
    statistics.count_miss += score.nmiss
    statistics.total_hits += (
        score.n300
        + score.n100
        + score.n50
        + score.ngeki
        + score.nkatu
        + nlarge_tick_hit
        + nlarge_tick_miss
        + nsmall_tick_hit
    )

    if score.gamemode in {GameMode.FRUITS, GameMode.FRUITSRX}:
        statistics.count_miss += nlarge_tick_miss
        statistics.count_50 += nsmall_tick_hit
        statistics.count_100 += nlarge_tick_hit

    if current and score.passed and has_pp and version is None:
        statistics.pp, statistics.hit_accuracy = await calculate_user_pp(session, statistics.user_id, score.gamemode)

    if add_to_db:
        session.add(mouthly_playcount)
    return previous_leader


async def _process_beatmap_playcount(session: AsyncSession, beatmap_id: int, user_id: int):
    beatmap_playcount = (
        await session.exec(
            select(BeatmapPlaycounts).where(
                BeatmapPlaycounts.beatmap_id == beatmap_id,
                BeatmapPlaycounts.user_id == user_id,
            )
        )
    ).first()
    if beatmap_playcount is None:
        beatmap_playcount = BeatmapPlaycounts(beatmap_id=beatmap_id, user_id=user_id, playcount=1)
        session.add(beatmap_playcount)
        logger.debug(
            "Created beatmap playcount record for user {user_id} on beatmap {beatmap_id}",
            user_id=user_id,
            beatmap_id=beatmap_id,
        )
    else:
        beatmap_playcount.playcount += 1
        logger.debug(
            "Incremented beatmap playcount for user {user_id} on beatmap {beatmap_id} to {count}",
            user_id=user_id,
            beatmap_id=beatmap_id,
            count=beatmap_playcount.playcount,
        )


async def process_user(
    session: AsyncSession,
    redis: Redis,
    fetcher: "Fetcher",
    user: User,
    score: "Score",
    beatmap_length: int,
    beatmap_status: BeatmapRankStatus,
):
    """Process a user's statistics and score performance after a score submission.

    Args:
        session: The database session to use for processing.
        redis: The Redis client to use for caching and queuing tasks.
        fetcher: An object responsible for fetching external data, such as beatmap information or PP calculations.
        user: The user whose score is being processed.
        score: The score that was submitted and needs to be processed.
        beatmap_length: The original length of the beatmap in seconds, used for calculating playtime and validity.
        beatmap_status: The ranking status of the beatmap, used to determine if PP and leaderboard updates should be applied.
    """  # noqa: E501
    score_id = score.id
    user_id = user.id
    logger.info(
        "Processing score {score_id} for user {user_id} on beatmap {beatmap_id}",
        score_id=score_id,
        user_id=user_id,
        beatmap_id=score.beatmap_id,
    )
    beatmap = await score.awaitable_attrs.beatmap
    if not score.is_current(beatmap):
        # A queued submission may finish after the map was replaced.
        score.ranked = False
    await _process_score_pp(score, session, redis, fetcher)
    await session.flush()

    previous_leader = await _process_statistics(
        session,
        user,
        score,
        beatmap_length,
        beatmap_status,
    )
    score.processed = True
    await session.flush()
    await _process_score_events(score, session, previous_leader)
    logger.info(
        "Finished processing score {score_id} for user {user_id}",
        score_id=score_id,
        user_id=user_id,
    )
