"""Pydantic schema models for osu! API v2 matches endpoints.

Defines response structures and enumerations matching the official osu! API v2
``/api/v2/matches`` and ``/api/v2/matches/{match}`` specifications.
"""

from datetime import datetime
from enum import StrEnum
from typing import Any

from app.models.model import UTCBaseModel
from app.models.score import GameMode

from pydantic import BaseModel, ConfigDict, Field, SerializerFunctionWrapHandler, model_serializer


class MatchSort(StrEnum):
    """Sort options for the matches listing endpoint."""

    ID_DESC = "id_desc"
    ID_ASC = "id_asc"


class MatchEventType(StrEnum):
    """Event type identifiers for multiplayer match history events."""

    HOST_CHANGED = "host-changed"
    MATCH_CREATED = "match-created"
    MATCH_DISBANDED = "match-disbanded"
    OTHER = "other"
    PLAYER_JOINED = "player-joined"
    PLAYER_KICKED = "player-kicked"
    PLAYER_LEFT = "player-left"


class MatchScoringType(StrEnum):
    """Win/scoring condition identifiers for a match game."""

    SCORE = "score"
    ACCURACY = "accuracy"
    COMBO = "combo"
    SCOREV2 = "scorev2"


class MatchTeamType(StrEnum):
    """Team mode identifiers for a match game."""

    HEAD_TO_HEAD = "head-to-head"
    TAG_COOP = "tag-coop"
    TEAM_VS = "team-vs"
    TAG_TEAM_VS = "tag-team-vs"


class MatchTeamColor(StrEnum):
    """Player team assignment in a match game."""

    NONE = "none"
    BLUE = "blue"
    RED = "red"


class MatchInfo(UTCBaseModel):
    """Summary metadata for a multiplayer match."""

    id: int
    start_time: datetime
    end_time: datetime | None = None
    name: str


class MatchListParams(BaseModel):
    """Echoed query parameters for the matches listing response."""

    limit: int
    sort: MatchSort
    active: bool | None = None


class MatchesListingResp(UTCBaseModel):
    """Response payload for ``GET /api/v2/matches``."""

    matches: list[MatchInfo]
    params: MatchListParams
    cursor: dict[str, int] | None = None
    cursor_string: str | None = None


class MatchScoreInfo(BaseModel):
    """Multiplayer slot/team metadata attached to a match game score."""

    model_config = ConfigDict(populate_by_name=True)

    slot: int
    team: MatchTeamColor
    passed: bool = Field(validation_alias="pass", serialization_alias="pass")

    @model_serializer(mode="wrap")
    def _serialize(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        if "passed" in data:
            data["pass"] = data.pop("passed")
        return data


class MatchEventDetail(BaseModel):
    """Detail payload of a ``MatchEvent``."""

    type: MatchEventType
    text: str | None = None

    @model_serializer(mode="wrap")
    def _serialize(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        if data.get("text") is None:
            data.pop("text", None)
        return data


class MatchGame(UTCBaseModel):
    """Details of a single beatmap round played inside a multiplayer match."""

    beatmap_id: int
    id: int
    start_time: datetime
    end_time: datetime | None = None
    match_id: int
    mode: GameMode
    mode_int: int
    scoring_type: MatchScoringType
    team_type: MatchTeamType
    mods: list[str]
    beatmap: dict[str, Any] | None = None
    scores: list[dict[str, Any]] = Field(default_factory=list)


class MatchEvent(UTCBaseModel):
    """A single lifecycle or gameplay event in a multiplayer match."""

    id: int
    detail: MatchEventDetail
    timestamp: datetime
    user_id: int | None = None
    game: MatchGame | None = None

    @model_serializer(mode="wrap")
    def _serialize(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        if data.get("game") is None:
            data.pop("game", None)
        return data


class MatchResp(UTCBaseModel):
    """Response payload for ``GET /api/v2/matches/{match}``."""

    match: MatchInfo
    events: list[MatchEvent]
    users: list[dict[str, Any]]
    first_event_id: int
    latest_event_id: int
    current_game_id: int | None = None
