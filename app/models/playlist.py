from datetime import datetime
from enum import IntEnum

from app.models.error import ErrorType, RequestError
from app.models.mods import APIMod
from app.models.score import ScoreVersion

from pydantic import BaseModel, Field


class WinCondition(IntEnum):
    """Enumeration for win conditions in a playlist item."""

    SCORE = 0
    ACCURACY = 1
    COMBO = 2
    PP = 3


def validate_playlist_score_versions(
    required_mods: list[APIMod], allowed_mods: list[APIMod], win_condition: WinCondition | None
) -> None:
    """Reject incompatible required versions and optional changes to the score scale."""

    required_versions = {mod["acronym"] for mod in required_mods if mod["acronym"] in ScoreVersion}
    if len(required_versions) > 1:
        raise RequestError(
            ErrorType.PLAYLIST_SCORE_VERSION_MISMATCH,
            {"error": "SV1 and SV2 cannot both be required"},
        )
    if win_condition not in {None, WinCondition.SCORE}:
        return
    allowed_versions = {mod["acronym"] for mod in allowed_mods if mod["acronym"] in ScoreVersion}
    if allowed_versions - required_versions:
        raise RequestError(
            ErrorType.PLAYLIST_SCORE_VERSION_MISMATCH,
            {"error": "Score version mods must be required, not optional, for score-based playlists"},
        )


class PlaylistItem(BaseModel):
    id: int = Field(default=0, ge=-1)
    owner_id: int
    beatmap_id: int
    beatmap_checksum: str = ""
    ruleset_id: int = 0
    required_mods: list[APIMod] = Field(default_factory=list)
    allowed_mods: list[APIMod] = Field(default_factory=list)
    expired: bool = False
    playlist_order: int = 0
    played_at: datetime | None = None
    star_rating: float = 0.0
    freestyle: bool = False
    win_condition: WinCondition | None = None
