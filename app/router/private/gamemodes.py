"""Game modes API endpoint.

Provides information about all supported game modes in the system.
"""

from app.config import settings
from app.models.score import (
    RULESETS_VERSION_HASH,
    GameMode,
    ruleset_dll_url,
    ruleset_download_url,
    ruleset_file_info,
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


class GameModeVersionFileInfo(BaseModel):
    """Published file metadata of a registered custom ruleset version.

    Attributes:
        sha256sum: SHA-256 checksum of the published file.
        filename: File name of the published file.
        size: Size of the published file in bytes.
    """

    sha256sum: str = Field(description="SHA-256 checksum of the published file")
    filename: str = Field(description="File name of the published file")
    size: int = Field(description="Size of the published file in bytes")


class GameModeVersionInfo(BaseModel):
    """Version and release information of a registered custom game mode.

    Attributes:
        id: Numeric game mode ID.
        name: Game mode name.
        readable: Human-readable game mode name.
        latest_version: Latest ruleset version.
        versions: Mapping of ruleset versions to their MD5 hashes.
        download_url: Direct release download link of the latest published ruleset file.
        dll_url: Direct release download link of the latest standalone ruleset assembly.
        package_url: Direct release download link of the latest resource package.
        file: Published file metadata of the latest version, when recorded.
    """

    id: int = Field(description="Numeric game mode ID")
    name: str = Field(description="Game mode name")
    readable: str = Field(description="Human-readable game mode name")
    latest_version: str = Field(description="Latest ruleset version")
    versions: dict[str, str] = Field(description="Mapping of ruleset version to its MD5 hash")
    download_url: str | None = Field(description="Direct release download link of the latest published ruleset file")
    dll_url: str | None = Field(
        default=None, description="Direct release download link of the latest standalone ruleset assembly"
    )
    package_url: str | None = Field(
        default=None, description="Direct release download link of the latest resource package"
    )
    file: GameModeVersionFileInfo | None = Field(
        default=None,
        description="Published file metadata (sha256sum, filename, size) of the latest version",
    )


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
        file_info = ruleset_file_info(mode, latest_version) if latest_version else None
        gamemodes.append(
            GameModeVersionInfo(
                id=int(mode),
                name=str(mode),
                readable=mode.readable(),
                latest_version=latest_version,
                versions=entry["versions"],
                download_url=ruleset_download_url(mode, latest_version) if latest_version else None,
                dll_url=ruleset_dll_url(mode, latest_version) if latest_version else None,
                package_url=ruleset_package_url(mode, latest_version) if latest_version else None,
                file=GameModeVersionFileInfo(
                    sha256sum=file_info["sha256sum"],
                    filename=file_info["filename"],
                    size=file_info["size"],
                )
                if file_info
                else None,
            )
        )

    # Sort by ID
    gamemodes.sort(key=lambda x: x.id)

    return GameModeVersionsResponse(
        gamemodes=gamemodes,
        total=len(gamemodes),
    )
