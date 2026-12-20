"""Ruleset asset router.

Serves the main ruleset assemblies and their resource packages (localized
satellite assemblies) under stable, immutable URLs, so the game client downloads
custom rulesets from this server instead of the release host directly.
"""

from typing import Annotated

from app.config import settings
from app.dependencies.rate_limit import create_rate_limiter
from app.log import log
from app.models.error import ErrorType, RequestError
from app.models.score import GameMode, ruleset_assembly_name
from app.service.ruleset_assets import (
    AssetKind,
    RulesetAssetNotFoundError,
    RulesetAssetUnavailableError,
    ruleset_asset_service,
)

from fastapi import APIRouter, Depends, HTTPException, Path
from fastapi.responses import FileResponse
from pyrate_limiter import Duration, Rate

router = APIRouter(tags=["Rulesets"])
logger = log("RulesetAssets")

# Versioned asset URLs never change, so clients may keep them indefinitely.
CACHE_CONTROL = "public, max-age=31536000, immutable"

RATE_LIMITERS = (
    [Depends(create_rate_limiter(Rate(60, Duration.MINUTE), bucket_key="rate-limit:rulesets:minute"))]
    if settings.enable_rate_limit
    else []
)

ASSET_RESPONSES: dict[int | str, dict[str, object]] = {
    200: {"description": "The requested ruleset asset.", "content": {"application/octet-stream": {}}},
    404: {"description": "The mode, version or asset is not published by this server."},
    503: {"description": "The asset could not be fetched or failed integrity validation."},
}


@router.get(
    "/rulesets/{mode}/{version}/dll",
    name="Download ruleset assembly",
    response_class=FileResponse,
    responses=ASSET_RESPONSES,
    dependencies=RATE_LIMITERS,
    description=(
        "Download the main assembly of a registered custom ruleset version. "
        "The URL is stable and its content never changes once published."
    ),
)
async def download_ruleset_dll(
    mode: Annotated[str, Path(description="Custom game mode name. Example: tau")],
    version: Annotated[str, Path(description="Registered ruleset version. Example: 2026.1219.0")],
) -> FileResponse:
    """Download a ruleset's main assembly.

    Args:
        mode: The requested custom game mode.
        version: The requested ruleset version.

    Returns:
        FileResponse: The verified ruleset assembly.

    Raises:
        RequestError: If the mode or version is not registered.
        HTTPException: If the asset cannot be fetched or fails validation.
    """
    return await _serve_asset(mode, version, "dll")


@router.get(
    "/rulesets/{mode}/{version}/package",
    name="Download ruleset resource package",
    response_class=FileResponse,
    responses=ASSET_RESPONSES,
    dependencies=RATE_LIMITERS,
    description=(
        "Download the resource package (main assembly, localized satellite assemblies and manifest) "
        "of a registered custom ruleset version. The URL is stable and its content never changes once published."
    ),
)
async def download_ruleset_package(
    mode: Annotated[str, Path(description="Custom game mode name. Example: tau")],
    version: Annotated[str, Path(description="Registered ruleset version. Example: 2026.1219.0")],
) -> FileResponse:
    """Download a ruleset resource package.

    Args:
        mode: The requested custom game mode.
        version: The requested ruleset version.

    Returns:
        FileResponse: The verified resource package zip.

    Raises:
        RequestError: If the mode or version is not registered or has no package.
        HTTPException: If the asset cannot be fetched or fails validation.
    """
    return await _serve_asset(mode, version, "package")


async def _serve_asset(mode: str, version: str, kind: AssetKind) -> FileResponse:
    parsed_mode = GameMode.parse(mode)
    if parsed_mode is None:
        raise RequestError(ErrorType.NOT_FOUND)

    assembly_name = ruleset_assembly_name(parsed_mode)
    if assembly_name is None:
        raise RequestError(ErrorType.NOT_FOUND)

    try:
        path = await ruleset_asset_service.get_asset(parsed_mode, version, kind)
    except RulesetAssetNotFoundError:
        raise RequestError(ErrorType.NOT_FOUND) from None
    except RulesetAssetUnavailableError as exc:
        logger.error(f"Ruleset {kind} for {mode}/{version} is unavailable: {exc}")
        raise HTTPException(status_code=503, detail="Ruleset asset is temporarily unavailable") from exc

    filename = f"{assembly_name}.dll" if kind == "dll" else f"{assembly_name}-{version}.zip"

    return FileResponse(
        path,
        media_type="application/octet-stream",
        filename=filename,
        headers={"Cache-Control": CACHE_CONTROL},
    )
