"""Custom ruleset release discovery and metadata merging.

Periodically lists the custom rulesets GitHub releases, reads each release's
``manifest.json`` asset and merges the described files and version hashes into
the in-memory ruleset registries (`RULESETS_VERSION_HASH` and `RULESET_FILES`).
The API serves those metadata as direct release download links, so clients
download and verify ruleset files themselves without going through the server.
"""

from __future__ import annotations

import asyncio
import json
import re
from typing import Any, cast

from app.config import settings
from app.log import service_logger
from app.models.score import (
    RULESET_FILES,
    RULESETS_VERSION_HASH,
    GameMode,
    RulesetFileEntry,
    VersionEntry,
    ruleset_assembly_name,
)
from app.service.ruleset_assets import (
    MAX_ASSET_SIZE,
    VERSION_PATTERN,
    RulesetReleaseFileError,
    is_release_filename,
    ruleset_release_file_service,
)

import httpx

logger = service_logger("RulesetReleases")

MAX_MANIFEST_SIZE = 1024 * 1024
MAX_RELEASE_PAGES = 10
SHA256_PATTERN = re.compile(r"^[0-9a-fA-F]{64}$")


def version_sort_key(version: str) -> tuple[int, int, int, int, str]:
    """Return a sortable key for date-based ruleset versions like ``2026.1219.0``."""
    parts = version.split(".")
    try:
        year = int(parts[0])
        if len(parts) >= 2:
            month_day = parts[1].zfill(4)
            month = int(month_day[:2])
            day = int(month_day[2:])
        else:
            month = day = 0
        patch = int(parts[2]) if len(parts) >= 3 and parts[2].isdigit() else 0
    except (ValueError, IndexError):
        return 0, 0, 0, 0, version
    return year, month, day, patch, version


def _parse_file_entry(raw: Any) -> RulesetFileEntry | None:
    if not isinstance(raw, dict):
        return None
    filename = raw.get("filename")
    sha256sum = raw.get("sha256sum")
    size = raw.get("size")
    if not isinstance(filename, str) or not is_release_filename(filename):
        return None
    if not isinstance(sha256sum, str) or not SHA256_PATTERN.fullmatch(sha256sum):
        return None
    if not isinstance(size, int) or isinstance(size, bool) or size <= 0 or size > MAX_ASSET_SIZE:
        return None
    return {"filename": filename, "sha256sum": sha256sum.lower(), "size": size}


def parse_release_manifest(raw: Any) -> tuple[str, dict[GameMode, RulesetFileEntry]]:
    """Parse a release ``manifest.json`` into the version and file entries.

    Args:
        raw: Decoded JSON document of the manifest.

    Returns:
        tuple[str, dict[GameMode, RulesetFileEntry]]: The ``$version`` value and
            the file metadata keyed by game mode.

    Raises:
        ValueError: When the manifest shape or its ``$version`` is invalid.
    """
    if not isinstance(raw, dict):
        raise ValueError("release manifest is not an object")
    manifest = cast(dict[str, Any], raw)
    version = manifest.get("$version")
    if not isinstance(version, str) or not VERSION_PATTERN.fullmatch(version):
        raise ValueError(f"release manifest has an invalid $version: {version!r}")

    entries: dict[GameMode, RulesetFileEntry] = {}
    for key, value in manifest.items():
        if key == "$version":
            continue
        if not isinstance(key, str):
            continue
        mode = GameMode.parse(key)
        if mode is None or not mode.is_custom_ruleset():
            logger.warning(f"Ignoring unknown ruleset {key!r} in release manifest")
            continue
        entry = _parse_file_entry(value)
        if entry is None:
            logger.warning(f"Ignoring invalid release manifest entry for {key!r}")
            continue
        entries[mode] = entry
    return version, entries


class RulesetReleaseService:
    """Merges custom ruleset release manifests into the in-memory registries."""

    def __init__(self) -> None:
        self._refresh_lock = asyncio.Lock()

    def _headers(self) -> dict[str, str]:
        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        if settings.ruleset_github_token:
            headers["Authorization"] = f"Bearer {settings.ruleset_github_token}"
        return headers

    async def refresh(self) -> None:
        """Refresh release metadata from GitHub, logging and keeping old data on failure."""
        if self._refresh_lock.locked():
            return
        async with self._refresh_lock:
            try:
                await self._refresh_locked()
            except (httpx.HTTPError, ValueError, OSError) as exc:
                logger.warning(f"Failed to refresh custom ruleset releases: {exc}")

    async def _refresh_locked(self) -> None:
        async with httpx.AsyncClient(
            follow_redirects=True,
            timeout=settings.ruleset_request_timeout_seconds,
            headers=self._headers(),
        ) as client:
            releases = await self._fetch_releases(client)
            if not releases:
                return

            updated = 0
            for release in releases:
                if release.get("draft"):
                    continue
                tag = release.get("tag_name")
                if not isinstance(tag, str) or not VERSION_PATTERN.fullmatch(tag):
                    continue
                manifest_url = self._manifest_url(release)
                if manifest_url is None:
                    # Legacy releases published before the release manifest existed.
                    continue
                try:
                    manifest = await self._fetch_manifest(client, manifest_url)
                    version, entries = parse_release_manifest(manifest)
                except (httpx.HTTPError, ValueError, json.JSONDecodeError) as exc:
                    logger.warning(f"Failed to read ruleset release manifest for {tag}: {exc}")
                    continue

                for mode, file_info in entries.items():
                    if await self._apply_entry(mode, version, tag, file_info):
                        updated += 1

            if updated:
                logger.info(f"Custom ruleset release refresh registered {updated} new or updated entries")
            else:
                logger.debug("Custom ruleset release refresh found no new entries")

    async def _fetch_releases(self, client: httpx.AsyncClient) -> list[dict[str, Any]]:
        api_base = settings.ruleset_release_api_base_url.rstrip("/")
        repository = settings.ruleset_release_repository.strip("/")
        next_url: str | None = f"{api_base}/repos/{repository}/releases"
        params: dict[str, int] | None = {"per_page": 100}
        releases: list[dict[str, Any]] = []

        for _ in range(MAX_RELEASE_PAGES):
            if next_url is None:
                break
            response = await client.get(next_url, params=params)
            response.raise_for_status()
            payload: Any = response.json()
            if not isinstance(payload, list):
                raise ValueError("GitHub releases response is not a list")
            for item in payload:
                if isinstance(item, dict):
                    releases.append(cast(dict[str, Any], item))

            next_link = response.links.get("next")
            next_url = next_link.get("url") if isinstance(next_link, dict) else None
            params = None

        return releases

    @staticmethod
    def _manifest_url(release: dict[str, Any]) -> str | None:
        assets = release.get("assets")
        if not isinstance(assets, list):
            return None
        for asset in assets:
            if not isinstance(asset, dict):
                continue
            if asset.get("name") != "manifest.json":
                continue
            url = asset.get("browser_download_url")
            if isinstance(url, str) and url:
                return url
        return None

    async def _fetch_manifest(self, client: httpx.AsyncClient, url: str) -> Any:
        response = await client.get(url)
        response.raise_for_status()
        if len(response.content) > MAX_MANIFEST_SIZE:
            raise ValueError("release manifest is too large")
        return response.json()

    async def _apply_entry(
        self,
        mode: GameMode,
        version: str,
        release_tag: str,
        file_info: RulesetFileEntry,
    ) -> bool:
        # The release tag is part of the download path and may differ from the manifest's
        # $version (for example, a "v" prefix), so keep it with the registered file.
        registered_file = cast(RulesetFileEntry, {**file_info, "release_tag": release_tag})
        existing_entry = RULESETS_VERSION_HASH.get(mode)
        existing_md5 = existing_entry.get("versions", {}).get(version) if existing_entry is not None else None
        existing_file = RULESET_FILES.get(mode, {}).get(version)
        if existing_md5 is not None and existing_file == registered_file:
            return False

        try:
            path = await ruleset_release_file_service.fetch_release_file(
                mode, version, registered_file, release_tag=release_tag
            )
            md5 = ruleset_release_file_service.main_dll_md5(path, mode=mode)
        except RulesetReleaseFileError as exc:
            logger.warning(f"Could not process release file for {mode}/{version}: {exc}")
            return False

        entry = existing_entry
        if entry is None:
            new_entry: VersionEntry = {"latest-version": "", "versions": {}}
            RULESETS_VERSION_HASH[mode] = new_entry
            entry = new_entry
        entry["versions"][version] = md5
        latest = entry.get("latest-version", "")
        if not latest or version_sort_key(version) > version_sort_key(latest):
            entry["latest-version"] = version
        assembly_name = ruleset_assembly_name(mode)
        if assembly_name is not None:
            entry["assembly-name"] = assembly_name
        RULESET_FILES.setdefault(mode, {})[version] = registered_file
        filename = registered_file["filename"]
        size = registered_file["size"]
        logger.info(f"Registered ruleset {mode}/{version}: {filename} ({size} bytes, md5 {md5})")
        return True


ruleset_release_service = RulesetReleaseService()
