"""Game modes API endpoint.

Provides information about all supported game modes in the system.
"""

from app.config import settings
from app.models.score import (
    RULESETS_VERSION_HASH,
    GameMode,
    ruleset_dll_url,
    ruleset_package_info,
    ruleset_package_url,
)

from .router import router

from pydantic import BaseModel, Field


class GameModeInfo(BaseModel):
    """Game mode information.

    Attributes:
        id: Numeric game mode ID.
        name: Game mode name.
        readable: Human-readable game mode name.
        is_official: Whether this is an official mode.
        is_custom_ruleset: Whether this is a custom ruleset.
    """

    id: int = Field(description="Numeric game mode ID")
    name: str = Field(description="Game mode name")
    readable: str = Field(description="Human-readable game mode name")
    is_official: bool = Field(description="Whether this is an official mode")
    is_custom_ruleset: bool = Field(description="Whether this is a custom ruleset")


class GameModesResponse(BaseModel):
    """Game modes list response.

    Attributes:
        gamemodes: List of game modes.
        total: Total number of game modes.
        enable_rx: Whether RX mode is enabled.
        enable_ap: Whether AP mode is enabled.
    """

    gamemodes: list[GameModeInfo] = Field(description="List of game modes")
    total: int = Field(description="Total number of game modes")
    enable_rx: bool = Field(description="Whether RX mode is enabled")
    enable_ap: bool = Field(description="Whether AP mode is enabled")


class GameModeVersionInfo(BaseModel):
    """Version and release information of a registered custom game mode.

    Attributes:
        id: Numeric game mode ID.
        name: Game mode name.
        readable: Human-readable game mode name.
        latest_version: Latest ruleset version.
        versions: Mapping of ruleset versions to their MD5 hashes.
        download_url: Direct download link of the latest ruleset assembly.
        dll_url: Direct download link of the latest ruleset assembly.
        package_url: Download link of the latest resource package (localized satellite assemblies).
        package_sha256: SHA-256 of the latest resource package, when recorded.
        package_size: Size in bytes of the latest resource package, when recorded.
    """

    id: int = Field(description="Numeric game mode ID")
    name: str = Field(description="Game mode name")
    readable: str = Field(description="Human-readable game mode name")
    latest_version: str = Field(description="Latest ruleset version")
    versions: dict[str, str] = Field(description="Mapping of ruleset version to its MD5 hash")
    download_url: str | None = Field(description="Direct download link of the latest ruleset assembly")
    dll_url: str | None = Field(default=None, description="Direct download link of the latest ruleset assembly")
    package_url: str | None = Field(default=None, description="Download link of the latest resource package")
    package_sha256: str | None = Field(default=None, description="SHA-256 of the latest resource package")
    package_size: int | None = Field(default=None, description="Size in bytes of the latest resource package")


class GameModeVersionsResponse(BaseModel):
    """Game modes version list response.

    Attributes:
        gamemodes: List of registered custom game modes with version information.
        total: Total number of registered custom game modes.
    """

    gamemodes: list[GameModeVersionInfo] = Field(
        description="List of registered custom game modes with version information"
    )
    total: int = Field(description="Total number of registered custom game modes")


@router.get(
    "/gamemodes",
    response_model=GameModesResponse,
    tags=["Game Modes", "g0v0 API"],
    name="Get game modes list",
    description="Get all supported game modes and their corresponding IDs",
)
async def get_gamemodes() -> GameModesResponse:
    gamemodes = []

    # Iterate through all game modes
    for mode in GameMode:
        gamemodes.append(
            GameModeInfo(
                id=int(mode),
                name=str(mode),
                readable=mode.readable(),
                is_official=mode.is_official(),
                is_custom_ruleset=mode.is_custom_ruleset(),
            )
        )

    # Sort by ID
    gamemodes.sort(key=lambda x: x.id)

    return GameModesResponse(
        gamemodes=gamemodes,
        total=len(gamemodes),
        enable_rx=settings.enable_rx,
        enable_ap=settings.enable_ap,
    )


@router.get(
    "/gamemodes/versions",
    response_model=GameModeVersionsResponse,
    tags=["Game Modes", "g0v0 API"],
    name="Get game mode versions",
    description="Get version, hash and download link details of registered custom game modes",
)
async def get_gamemode_versions() -> GameModeVersionsResponse:
    """Get version information of all registered custom game modes.

    Only custom rulesets that have been registered at startup (i.e. enabled)
    are returned. Official game modes ship with the client and have no
    version information.

    Returns:
        GameModeVersionsResponse with version details per registered custom game mode.
    """
    gamemodes = []

    # Iterate through all registered custom game modes
    for mode, entry in RULESETS_VERSION_HASH.items():
        latest_version = entry["latest-version"]
        package_info = ruleset_package_info(mode, latest_version) if latest_version else None
        gamemodes.append(
            GameModeVersionInfo(
                id=int(mode),
                name=str(mode),
                readable=mode.readable(),
                latest_version=latest_version,
                versions=entry["versions"],
                download_url=ruleset_dll_url(mode, latest_version) if latest_version else None,
                dll_url=ruleset_dll_url(mode, latest_version) if latest_version else None,
                package_url=ruleset_package_url(mode, latest_version) if latest_version else None,
                package_sha256=package_info.get("sha256") if package_info else None,
                package_size=package_info.get("size") if package_info else None,
            )
        )

    # Sort by ID
    gamemodes.sort(key=lambda x: x.id)

    return GameModeVersionsResponse(
        gamemodes=gamemodes,
        total=len(gamemodes),
    )
