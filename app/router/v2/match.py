"""Matches endpoints for osu! API v2.

Implements ``GET /api/v2/matches`` and ``GET /api/v2/matches/{match}`` in accordance
with https://osu.ppy.sh/docs/#matches over the server's unified multiplayer room
storage (supporting both osu!stable and osu!(lazer) realtime multiplayer rooms).
"""

from typing import Annotated

from app.database.user import User
from app.dependencies.api_version import APIVersion
from app.dependencies.database import Database
from app.dependencies.user import get_optional_user
from app.helpers import asset_proxy_response
from app.models.match import MatchesListingResp, MatchResp
from app.service.match import (
    DEFAULT_EVENTS_LIMIT,
    DEFAULT_MATCHES_LIMIT,
    decode_match_cursor,
    get_match_detail,
    get_matches_listing,
)

from .router import router

from fastapi import Path, Query, Request, Security


def _cursor_values(request: Request) -> dict[str, str]:
    """Extract split ``cursor[<key>]`` query parameters when sent by clients."""
    values: dict[str, str] = {}
    for key, value in request.query_params.multi_items():
        if key.startswith("cursor[") and key.endswith("]"):
            values[key[len("cursor[") : -1]] = value
    return values


@router.get(
    "/matches",
    response_model=MatchesListingResp,
    tags=["Matches"],
    name="Get Matches Listing",
    description="Returns a list of multiplayer matches.",
)
async def router_get_matches_listing(
    request: Request,
    db: Database,
    current_user: Annotated[User | None, Security(get_optional_user, scopes=["public"])],
    limit: Annotated[
        int,
        Query(description="Maximum number of matches (50 default, 1 minimum, 50 maximum)."),
    ] = DEFAULT_MATCHES_LIMIT,
    sort: Annotated[
        str | None,
        Query(description="`id_desc` for newest first; `id_asc` for oldest first. Defaults to `id_desc`."),
    ] = None,
    active: Annotated[
        bool | None,
        Query(
            description=(
                "`true` for active matches only; `false` for inactive matches only. "
                "Defaults to not specified, returning both."
            )
        ),
    ] = None,
    cursor_string: Annotated[
        str | None,
        Query(description="CursorString for pagination."),
    ] = None,
) -> MatchesListingResp:
    """Retrieve a paginated list of multiplayer matches.

    Args:
        request: FastAPI request (for split ``cursor[match_id]`` query params).
        db: Database session dependency.
        current_user: Optional authenticated user (validates OAuth ``public`` scope).
        limit: Maximum number of matches to return (1-50, clamped).
        sort: Sort direction (``id_desc`` or ``id_asc``).
        active: Filter by active/inactive match state.
        cursor_string: Encoded pagination cursor.

    Returns:
        MatchesListingResp: Paginated match list and next-page cursor.
    """
    cursor_match_id = decode_match_cursor(cursor_string, _cursor_values(request))
    return await get_matches_listing(
        db,
        limit=limit,
        sort=sort,
        active=active,
        cursor_match_id=cursor_match_id,
    )


@router.get(
    "/matches/{match}",
    response_model=MatchResp,
    tags=["Matches"],
    name="Get Match",
    description="Returns details of the specified multiplayer match, including events, games, scores, and users.",
)
@asset_proxy_response
async def router_get_match(
    db: Database,
    api_version: APIVersion,
    current_user: Annotated[User | None, Security(get_optional_user, scopes=["public"])],
    match: Annotated[int, Path(description="Match ID.")],
    before: Annotated[
        int | None,
        Query(ge=0, description="Filter for match events before the specified MatchEvent.id."),
    ] = None,
    after: Annotated[
        int | None,
        Query(ge=0, description="Filter for match events after the specified MatchEvent.id."),
    ] = None,
    limit: Annotated[
        int,
        Query(description="Maximum number of match events (100 default, 1 minimum, 101 maximum)."),
    ] = DEFAULT_EVENTS_LIMIT,
) -> MatchResp:
    """Retrieve details and event history for a single multiplayer match.

    Args:
        db: Database session dependency.
        api_version: Requested ``x-api-version`` header version.
        current_user: Optional authenticated user (validates OAuth ``public`` scope).
        match: Match (room) ID.
        before: Return events with ID less than this cursor.
        after: Return events with ID greater than this cursor.
        limit: Maximum number of events to return (1-101, clamped).

    Returns:
        MatchResp: Match metadata, event history, users, and current game ID.
    """
    if current_user is not None:
        await db.refresh(current_user)

    return await get_match_detail(
        db,
        match_id=match,
        limit=limit,
        after=after,
        before=before,
        api_version=api_version,
        current_user=current_user,
    )
