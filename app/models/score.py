from datetime import datetime
from enum import Enum, StrEnum
from typing import TYPE_CHECKING, NamedTuple, NotRequired, TypedDict, cast
from urllib.parse import quote

from app.config import settings

from .mods import API_MODS, APIMod, normalize_direct_rate

from pydantic import BaseModel, Field, ValidationInfo, field_serializer, field_validator


class RulesetFileEntry(TypedDict):
    filename: str
    sha256sum: str
    size: int
    release_tag: NotRequired[str]


VersionEntry = TypedDict(
    "VersionEntry",
    {
        "latest-version": str,
        "versions": dict[str, str],
        "assembly-name": NotRequired[str],
    },
)

if TYPE_CHECKING:
    from app.database import Score


class RulesetCheckResult(NamedTuple):
    is_current: bool
    latest_version: str = ""
    current_version: str | None = None
    download_url: str | None = None

    def __bool__(self) -> bool:
        return self.is_current

    @property
    def error_msg(self) -> str | None:
        if self.is_current:
            return None
        if not self.latest_version:
            return "Ruleset version metadata is not available."
        msg = f"Ruleset is outdated. Latest version: {self.latest_version}."
        if self.current_version:
            msg += f" Current version: {self.current_version}."
        if self.download_url:
            msg += f" Download at: {self.download_url}"
        return msg


class GameMode(StrEnum):
    OSU = "osu"
    TAIKO = "taiko"
    FRUITS = "fruits"
    MANIA = "mania"

    OSURX = "osurx"
    OSUAP = "osuap"
    TAIKORX = "taikorx"
    FRUITSRX = "fruitsrx"

    SENTAKKI = "Sentakki"
    TAU = "tau"
    RUSH = "rush"
    HISHIGATA = "hishigata"
    SOYOKAZE = "soyokaze"

    def __int__(self) -> int:
        return {
            GameMode.OSU: 0,
            GameMode.TAIKO: 1,
            GameMode.FRUITS: 2,
            GameMode.MANIA: 3,
            GameMode.OSURX: 0,
            GameMode.OSUAP: 0,
            GameMode.TAIKORX: 1,
            GameMode.FRUITSRX: 2,
            GameMode.SENTAKKI: 10,
            GameMode.TAU: 11,
            GameMode.RUSH: 12,
            GameMode.HISHIGATA: 13,
            GameMode.SOYOKAZE: 14,
        }[self]

    def __str__(self) -> str:
        return self.value

    @classmethod
    def from_int(cls, v: int) -> "GameMode":
        return {
            0: GameMode.OSU,
            1: GameMode.TAIKO,
            2: GameMode.FRUITS,
            3: GameMode.MANIA,
            10: GameMode.SENTAKKI,
            11: GameMode.TAU,
            12: GameMode.RUSH,
            13: GameMode.HISHIGATA,
            14: GameMode.SOYOKAZE,
        }[v]

    @classmethod
    def from_int_extra(cls, v: int) -> "GameMode":
        gamemode = {
            4: GameMode.OSURX,
            5: GameMode.OSUAP,
            6: GameMode.TAIKORX,
            7: GameMode.FRUITSRX,
        }.get(v)
        return gamemode or cls.from_int(v)

    def readable(self) -> str:
        return {
            GameMode.OSU: "osu!",
            GameMode.TAIKO: "osu!taiko",
            GameMode.FRUITS: "osu!catch",
            GameMode.MANIA: "osu!mania",
            GameMode.OSURX: "osu!relax",
            GameMode.OSUAP: "osu!autopilot",
            GameMode.TAIKORX: "taiko relax",
            GameMode.FRUITSRX: "catch relax",
            GameMode.SENTAKKI: "sentakki",
            GameMode.TAU: "tau",
            GameMode.RUSH: "Rush!",
            GameMode.HISHIGATA: "hishigata",
            GameMode.SOYOKAZE: "soyokaze!",
        }[self]

    def is_official(self) -> bool:
        return self in {
            GameMode.OSU,
            GameMode.TAIKO,
            GameMode.FRUITS,
            GameMode.MANIA,
            GameMode.OSURX,
            GameMode.OSUAP,
            GameMode.TAIKORX,
            GameMode.FRUITSRX,
        }

    def is_custom_ruleset(self) -> bool:
        return not self.is_official()

    def to_base_ruleset(self) -> "GameMode":
        gamemode = {
            GameMode.OSURX: GameMode.OSU,
            GameMode.OSUAP: GameMode.OSU,
            GameMode.TAIKORX: GameMode.TAIKO,
            GameMode.FRUITSRX: GameMode.FRUITS,
        }.get(self)
        return gamemode or self

    def to_special_mode(self, mods: list[APIMod] | list[str]) -> "GameMode":
        if self not in (GameMode.OSU, GameMode.TAIKO, GameMode.FRUITS):
            return self
        if not settings.enable_rx and not settings.enable_ap:
            return self
        if len(mods) > 0 and isinstance(mods[0], dict):
            mods = [mod["acronym"] for mod in cast(list[APIMod], mods)]
        if "AP" in mods and settings.enable_ap:
            return GameMode.OSUAP
        if "RX" in mods and settings.enable_rx:
            return {
                GameMode.OSU: GameMode.OSURX,
                GameMode.TAIKO: GameMode.TAIKORX,
                GameMode.FRUITS: GameMode.FRUITSRX,
            }[self]
        return self

    def check_ruleset_version(self, hash: str) -> RulesetCheckResult:
        if not settings.check_ruleset_version or self.is_official():
            return RulesetCheckResult(True)

        entry = RULESETS_VERSION_HASH.get(self)
        if not entry:
            # Verification is enabled, but neither the legacy baseline nor a successful
            # release refresh has registered this ruleset. Fail closed instead of
            # accepting arbitrary custom ruleset assemblies.
            return RulesetCheckResult(False)
        latest_version = entry["latest-version"]
        versions = entry["versions"]
        current_version = None
        # Check the latest version first so an update reusing an older assembly's
        # SHA-256 still counts as current.
        expected_hash = hash.strip().lower()
        is_current = versions.get(latest_version) == expected_hash
        if is_current:
            current_version = latest_version
        else:
            for version, version_hash in versions.items():
                if version_hash == expected_hash:
                    current_version = version
                    break
        return RulesetCheckResult(
            is_current=is_current,
            latest_version=latest_version,
            current_version=current_version,
            download_url=ruleset_download_url(self, latest_version) if not is_current else None,
        )

    @classmethod
    def parse(cls, v: str | int) -> "GameMode | None":
        try:
            if isinstance(v, int) or v.isdigit():
                return cls.from_int_extra(int(v))
            return cls[v.upper()]
        except (KeyError, ValueError):
            return None


# Assembly names of the custom rulesets, used when the metadata does not record them itself.
RULESET_ASSEMBLY_NAMES: dict[GameMode, str] = {
    GameMode.SENTAKKI: "osu.Game.Rulesets.Sentakki",
    GameMode.TAU: "osu.Game.Rulesets.Tau",
    GameMode.RUSH: "osu.Game.Rulesets.Rush",
    GameMode.HISHIGATA: "osu.Game.Rulesets.Hishigata",
    GameMode.SOYOKAZE: "osu.Game.Rulesets.Soyokaze",
}


class Rank(StrEnum):
    X = "X"
    XH = "XH"
    S = "S"
    SH = "SH"
    A = "A"
    B = "B"
    C = "C"
    D = "D"
    F = "F"

    @property
    def in_statisctics(self):
        return self in {
            Rank.X,
            Rank.XH,
            Rank.S,
            Rank.SH,
            Rank.A,
        }


# https://github.com/ppy/osu/blob/master/osu.Game/Rulesets/Scoring/HitResult.cs
class HitResult(StrEnum):
    NONE = "none"  # [Order(15)]

    MISS = "miss"  # [Order(5)]
    MEH = "meh"  # [Order(4)]
    OK = "ok"  # [Order(3)]
    GOOD = "good"  # [Order(2)]
    GREAT = "great"  # [Order(1)]
    PERFECT = "perfect"  # [Order(0)]

    SMALL_TICK_MISS = "small_tick_miss"  # [Order(12)]
    SMALL_TICK_HIT = "small_tick_hit"  # [Order(7)]
    LARGE_TICK_MISS = "large_tick_miss"  # [Order(11)]
    LARGE_TICK_HIT = "large_tick_hit"  # [Order(6)]

    SMALL_BONUS = "small_bonus"  # [Order(10)]
    LARGE_BONUS = "large_bonus"  # [Order(9)]

    IGNORE_MISS = "ignore_miss"  # [Order(14)]
    IGNORE_HIT = "ignore_hit"  # [Order(13)]

    COMBO_BREAK = "combo_break"  # [Order(16)]

    SLIDER_TAIL_HIT = "slider_tail_hit"  # [Order(8)]

    LEGACY_COMBO_INCREASE = "legacy_combo_increase"  # [Order(99)] @deprecated

    def is_hit(self) -> bool:
        return self not in (
            HitResult.NONE,
            HitResult.IGNORE_MISS,
            HitResult.COMBO_BREAK,
            HitResult.LARGE_TICK_MISS,
            HitResult.SMALL_TICK_MISS,
            HitResult.MISS,
        )

    def is_scorable(self) -> bool:
        return self not in (
            HitResult.NONE,
            HitResult.IGNORE_HIT,
            HitResult.IGNORE_MISS,
        )

    def is_basic(self) -> bool:
        """
        Check if a HitResult is a basic (non-tick, non-bonus) result.

        Based on: https://github.com/ppy/osu/blob/master/osu.Game/Rulesets/Scoring/HitResult.cs
        """
        if self in {HitResult.LEGACY_COMBO_INCREASE, HitResult.COMBO_BREAK}:
            return False

        # Check if it's scorable and not a tick or bonus
        is_tick = self in {
            HitResult.LARGE_TICK_HIT,
            HitResult.LARGE_TICK_MISS,
            HitResult.SMALL_TICK_HIT,
            HitResult.SMALL_TICK_MISS,
            HitResult.SLIDER_TAIL_HIT,
        }

        is_bonus = self in {HitResult.SMALL_BONUS, HitResult.LARGE_BONUS}

        return self.is_scorable() and not is_tick and not is_bonus


class LeaderboardType(Enum):
    GLOBAL = "global"
    FRIENDS = "friend"
    COUNTRY = "country"
    TEAM = "team"


class ScoreVersion(StrEnum):
    SV1 = "SV1"
    SV2 = "SV2"

    @classmethod
    def from_mods(cls, mods: list[str]) -> "ScoreVersion | None":
        """Return the scoring version marked by the mods, or None for standard scoring."""
        return next((version for version in cls if version in mods), None)


ScoreStatistics = dict[HitResult, int]


class SoloScoreSubmissionInfo(BaseModel):
    rank: Rank
    total_score: int = Field(ge=0, le=2**31 - 1)
    total_score_without_mods: int = Field(ge=0, le=2**31 - 1)
    accuracy: float = Field(ge=0, le=1)
    pp: float = Field(default=0, ge=0, le=2**31 - 1)
    max_combo: int = 0
    ruleset_id: int
    passed: bool = False
    mods: list[APIMod] = Field(default_factory=list)
    statistics: ScoreStatistics = Field(default_factory=dict)
    maximum_statistics: ScoreStatistics = Field(default_factory=dict)

    @field_validator("mods", mode="after")
    @classmethod
    def validate_mods(cls, mods: list[APIMod], info: ValidationInfo):
        incompatible_mods = set()
        # check incompatible mods
        for mod in mods:
            if mod["acronym"] in settings.disable_submission_mods:
                raise ValueError(f"Mod {mod['acronym']} is disabled for submission")
            if mod["acronym"] in incompatible_mods:
                raise ValueError(f"Mod {mod['acronym']} is incompatible with other mods")
            setting_mods = API_MODS[info.data["ruleset_id"]].get(mod["acronym"])
            if not setting_mods:
                raise ValueError(f"Invalid mod: {mod['acronym']}")
            incompatible_mods.add(mod["acronym"])
            incompatible_mods.update(setting_mods["IncompatibleMods"])
        # Store a number for every consumer, including multiplier and playtime.
        return [normalize_direct_rate(mod) for mod in mods]

    @field_serializer("statistics", "maximum_statistics", when_used="json")
    def serialize_statistics(self, v):
        """序列化统计字段，确保枚举值正确转换为字符串"""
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
        """序列化等级，确保枚举值正确转换为字符串"""
        if hasattr(v, "value"):
            return v.value
        return str(v)


class LegacyReplaySoloScoreInfo(TypedDict):
    online_id: int
    mods: list[APIMod]
    statistics: ScoreStatistics
    maximum_statistics: ScoreStatistics
    client_version: str
    rank: Rank
    user_id: int
    total_score_without_mods: int


RULESETS_VERSION_HASH: dict[GameMode, VersionEntry] = {}
RULESET_FILES: dict[GameMode, dict[str, RulesetFileEntry]] = {}


def init_ruleset_registries() -> None:
    """Clear the in-memory custom ruleset registries.

    Callers restore the persisted last-known-good metadata right afterwards and
    then merge newly published metadata from the release manifests in the
    background. Unknown hashes still fail closed.
    """
    RULESETS_VERSION_HASH.clear()
    RULESET_FILES.clear()


def ruleset_assembly_name(mode: GameMode) -> str | None:
    """Return the assembly short name of a registered custom ruleset.

    Args:
        mode: The custom game mode.

    Returns:
        str | None: The full assembly name (for example `osu.Game.Rulesets.Tau`), or
            `None` when the mode has no registered ruleset assembly.
    """
    entry = RULESETS_VERSION_HASH.get(mode)
    if entry is not None:
        assembly_name = entry.get("assembly-name")
        if assembly_name:
            return assembly_name
    return RULESET_ASSEMBLY_NAMES.get(mode)


def ruleset_file_info(mode: GameMode, version: str) -> RulesetFileEntry | None:
    """Return the release file metadata of a ruleset version.

    Args:
        mode: The custom game mode.
        version: The ruleset version.

    Returns:
        RulesetFileEntry | None: File name, SHA-256 checksum and size of the
            published file (plus the release tag it was published under, when
            recorded), or `None` when the version has no release manifest entry.
    """
    entry = RULESETS_VERSION_HASH.get(mode)
    if entry is None or version not in entry.get("versions", {}):
        return None
    return RULESET_FILES.get(mode, {}).get(version)


def ruleset_release_download_base_url() -> str:
    """Return the base URL of the release assets clients download rulesets from.

    Returns:
        str: Base URL without a trailing slash.
    """
    return settings.ruleset_release_download_base_url.rstrip("/")


def _ruleset_release_file_url(release_tag: str, filename: str) -> str:
    return f"{ruleset_release_download_base_url()}/{quote(release_tag, safe='')}/{quote(filename, safe='')}"


def _ruleset_file_download_url(version: str, file_info: RulesetFileEntry) -> str:
    return _ruleset_release_file_url(file_info.get("release_tag") or version, file_info["filename"])


def ruleset_dll_url(mode: GameMode, version: str) -> str | None:
    """Return the direct download URL of a ruleset's standalone main assembly.

    Manifest entries advertise their recorded file name and release tag.
    Versions registered before release manifests existed fall back to the
    conventional assembly file name under the version path.

    Args:
        mode: The custom game mode.
        version: A version registered for the mode.

    Returns:
        str | None: The absolute release asset URL, or `None` when the version is not
            registered or the mode has no known assembly name.
    """
    entry = RULESETS_VERSION_HASH.get(mode)
    if entry is None or version not in entry.get("versions", {}):
        return None
    file_info = ruleset_file_info(mode, version)
    if file_info is not None:
        return _ruleset_file_download_url(version, file_info)
    assembly_name = ruleset_assembly_name(mode)
    if assembly_name is None:
        return None
    return _ruleset_release_file_url(version, f"{assembly_name}.dll")


def ruleset_download_url(mode: GameMode, version: str) -> str | None:
    """Return the download URL of the file published for a ruleset version.

    Versions published with a release manifest point at the manifest's file;
    versions registered before release manifests existed fall back to the
    standalone assembly asset.

    Args:
        mode: The custom game mode.
        version: A version registered for the mode.

    Returns:
        str | None: The absolute release asset URL, or `None` when the version is not
            registered.
    """
    file_info = ruleset_file_info(mode, version)
    if file_info is not None:
        return _ruleset_file_download_url(version, file_info)
    return ruleset_dll_url(mode, version)


class ScoreData(BaseModel):
    """Score data used for PP calculation and score submission."""

    id: int
    mods: list[APIMod] = Field(default_factory=list)
    n300: int | None = Field(default=None)
    n100: int | None = Field(default=None)
    n50: int | None = Field(default=None)
    nmiss: int | None = Field(default=None)
    ngeki: int | None = Field(default=None)
    nkatu: int | None = Field(default=None)
    nlarge_tick_miss: int | None = Field(default=None)
    nlarge_tick_hit: int | None = Field(default=None)
    nslider_tail_hit: int | None = Field(default=None)
    nsmall_tick_hit: int | None = Field(default=None)
    nsmall_tick_miss: int | None = Field(default=None)
    maximum_statistics: ScoreStatistics = Field(default_factory=dict)
    total_score: int
    total_score_without_mods: int
    passed: bool
    rank: Rank
    user_id: int
    beatmap_id: int
    accuracy: float
    started_at: datetime
    ended_at: datetime
    map_md5: str
    max_combo: int
    gamemode: GameMode
    pp: float = 0
    ranked: bool
    has_replay: bool = False

    playlist_item_id: int | None = Field(default=None)
    room_id: int | None = Field(default=None)

    @classmethod
    def from_score(cls, score: "Score") -> "ScoreData":
        return cls(
            id=score.id,
            mods=score.mods,
            n300=score.n300,
            n100=score.n100,
            n50=score.n50,
            nmiss=score.nmiss,
            ngeki=score.ngeki,
            nkatu=score.nkatu,
            nlarge_tick_miss=score.nlarge_tick_miss,
            nlarge_tick_hit=score.nlarge_tick_hit,
            nslider_tail_hit=score.nslider_tail_hit,
            nsmall_tick_hit=score.nsmall_tick_hit,
            nsmall_tick_miss=score.nsmall_tick_miss,
            maximum_statistics=score.maximum_statistics,
            total_score=score.total_score,
            total_score_without_mods=score.total_score_without_mods,
            passed=score.passed,
            rank=score.rank,
            user_id=score.user_id,
            beatmap_id=score.beatmap_id,
            accuracy=score.accuracy,
            started_at=score.started_at,
            ended_at=score.ended_at,
            playlist_item_id=score.playlist_item_id,
            room_id=score.room_id,
            map_md5=score.map_md5,
            max_combo=score.max_combo,
            gamemode=score.gamemode,
            pp=score.pp,
            has_replay=score.has_replay,
            ranked=score.ranked,
        )
