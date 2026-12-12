from enum import IntEnum
from typing import Annotated, Any, Literal

from .score import Rank

from pydantic import BaseModel, BeforeValidator, Field, PlainSerializer


class BeatmapRankStatus(IntEnum):
    GRAVEYARD = -2
    WIP = -1
    PENDING = 0
    RANKED = 1
    APPROVED = 2
    QUALIFIED = 3
    LOVED = 4

    def has_leaderboard(self) -> bool:
        return self in {
            BeatmapRankStatus.RANKED,
            BeatmapRankStatus.APPROVED,
            BeatmapRankStatus.QUALIFIED,
            BeatmapRankStatus.LOVED,
        }

    def has_pp(self) -> bool:
        return self in {
            BeatmapRankStatus.RANKED,
            BeatmapRankStatus.APPROVED,
        }

    def ranked(self) -> bool:
        # https://osu.ppy.sh/wiki/Gameplay/Score/Ranked_score
        return self in {BeatmapRankStatus.RANKED, BeatmapRankStatus.APPROVED, BeatmapRankStatus.LOVED}


class Genre(IntEnum):
    ANY = 0
    UNSPECIFIED = 1
    VIDEO_GAME = 2
    ANIME = 3
    ROCK = 4
    POP = 5
    OTHER = 6
    NOVELTY = 7
    HIP_HOP = 9
    ELECTRONIC = 10
    METAL = 11
    CLASSICAL = 12
    FOLK = 13
    JAZZ = 14


class Language(IntEnum):
    ANY = 0
    UNSPECIFIED = 1
    ENGLISH = 2
    JAPANESE = 3
    CHINESE = 4
    INSTRUMENTAL = 5
    KOREAN = 6
    FRENCH = 7
    GERMAN = 8
    SWEDISH = 9
    # Keep the MySQL ENUM declaration order while using osu! language IDs.
    ITALIAN = 11
    SPANISH = 10
    RUSSIAN = 12
    POLISH = 13
    OTHER = 14


# Search uses upstream IDs. The persisted Language enum has the two names reversed.
_SEARCH_LANGUAGE_IDS = {language.name.lower(): language.value for language in Language}
_SEARCH_LANGUAGE_IDS.update(spanish=10, italian=11)


def _parse_search_language(v: Any) -> Any:
    if isinstance(v, str):
        value = v.strip().lower()
        return _SEARCH_LANGUAGE_IDS.get(value, value)
    return v


def _parse_dot_separated(v: Any) -> Any:
    """Normalise a multi-select query parameter into a list of raw values.

    FastAPI collects list-typed query parameters via ``getlist``, so a single
    ``r=A.B.C`` reaches the model as ``["A.B.C"]`` rather than a bare string.
    osu! clients join multi-select values with dots (``string.Join('.', ...)``),
    while repeated parameters (``r=A&r=B``) are equally valid, so both forms are
    flattened here. Empty segments left behind by e.g. ``r=`` are dropped so the
    field degrades to "no filter" instead of failing validation.
    """
    if isinstance(v, str):
        v = [v]
    elif not isinstance(v, (list, tuple)):
        return v

    values: list[Any] = []
    for item in v:
        if isinstance(item, str):
            values.extend(part for part in item.split(".") if part)
        else:
            values.append(item)
    return values


_PLAYED_ALIASES = {
    "any": "any",
    "played": "played",
    "unplayed": "unplayed",
    "true": "played",
    "false": "any",
    "1": "played",
    "0": "any",
    "on": "played",
    "off": "any",
    "yes": "played",
    "no": "any",
    "y": "played",
    "n": "any",
    "t": "played",
    "f": "any",
}


def _parse_played(v: Any) -> Any:
    """Normalise the ``played`` filter, accepting the legacy boolean spelling.

    osu! clients send ``played=any|played|unplayed``; older callers of this
    server sent ``played=true|false``, which maps onto the former as
    "only played" / "no filter".
    """
    if isinstance(v, bool):
        return "played" if v else "any"
    if isinstance(v, str):
        return _PLAYED_ALIASES.get(v.strip().lower(), v)
    return v


class SearchQueryModel(BaseModel):
    """Beatmap search query parameters model."""

    # model_config = ConfigDict(serialize_by_alias=True)

    q: str = Field("", description="Search keywords")
    c: Annotated[
        list[Literal["recommended", "converts", "follows", "spotlights", "featured_artists"]],
        BeforeValidator(_parse_dot_separated),
        PlainSerializer(lambda x: ".".join(x)),
    ] = Field(
        default_factory=list,
        description=(
            "General filters: recommended / converts (include converts) / "
            "follows (followed mappers) / spotlights / featured_artists"
        ),
    )
    m: int | None = Field(None, description="Game mode", alias="m")
    g: int | None = Field(None, description="Genre id, as defined by the osu! API")
    s: Literal[
        "any",
        "leaderboard",
        "ranked",
        "qualified",
        "loved",
        "favourites",
        "pending",
        "wip",
        "graveyard",
        "mine",
    ] = Field(
        default="leaderboard",
        description=(
            "Category: any / leaderboard (has leaderboard) / ranked / "
            "qualified / loved / favourites / pending / wip / graveyard / mine"
        ),
    )
    l: Annotated[int, BeforeValidator(_parse_search_language, json_schema_input_type=int | str)] = Field(  # noqa: E741
        0,
        ge=0,
        le=14,
        description="osu! language ID (0 = any); legacy English names such as 'chinese' are also accepted",
    )
    sort: Literal[
        "title_asc",
        "artist_asc",
        "difficulty_asc",
        "updated_asc",
        "ranked_asc",
        "rating_asc",
        "plays_asc",
        "favourites_asc",
        "relevance_asc",
        "nominations_asc",
        "title_desc",
        "artist_desc",
        "difficulty_desc",
        "updated_desc",
        "ranked_desc",
        "rating_desc",
        "plays_desc",
        "favourites_desc",
        "relevance_desc",
        "nominations_desc",
    ] = Field(
        ...,
        description=(
            "Sort by: title / artist / difficulty / updated / ranked / "
            "rating / plays / favourites / relevance / nominations"
        ),
    )
    e: Annotated[
        list[Literal["video", "storyboard"]],
        BeforeValidator(_parse_dot_separated),
        PlainSerializer(lambda x: ".".join(x)),
    ] = Field(default_factory=list, description="Extra: video / storyboard")
    r: Annotated[list[Rank], BeforeValidator(_parse_dot_separated), PlainSerializer(lambda x: ".".join(x))] = Field(
        default_factory=list, description="Achieved ranks"
    )
    played: Annotated[
        Literal["any", "played", "unplayed"],
        BeforeValidator(_parse_played, json_schema_input_type=Literal["any", "played", "unplayed"] | bool),
    ] = Field(
        default="any",
        description="Played filter: any / played / unplayed",
    )
    nsfw: bool = Field(
        default=False,
        description="Include explicit content",
    )
    cursor_string: str | None = Field(
        default=None,
        description="Cursor string for pagination",
    )


SearchQueryModel.model_rebuild()
