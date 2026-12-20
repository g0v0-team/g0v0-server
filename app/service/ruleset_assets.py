"""Fetching and inspection of published custom ruleset release files.

Clients download ruleset files directly from the release host and verify them
against the manifest metadata served by this server. The server only fetches
release files itself to derive the main assembly MD5 recorded in the ruleset
version table; verified downloads are kept in a local cache so restarts do not
fetch the same file again.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
from pathlib import Path
import re
from urllib.parse import quote
import uuid
import zipfile

from app.config import settings
from app.log import service_logger
from app.models.score import GameMode, RulesetFileEntry, ruleset_assembly_name

import httpx

logger = service_logger("RulesetAssets")

# Upper bound of any single release file, also enforced while streaming the download.
MAX_ASSET_SIZE = 64 * 1024 * 1024
CHUNK_SIZE = 64 * 1024

VERSION_PATTERN = re.compile(r"^[A-Za-z0-9._+-]+$")
ASSEMBLY_PATTERN = re.compile(r"^[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*$")
FILE_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._+-]*$")


class RulesetReleaseFileError(Exception):
    """A published ruleset release file could not be fetched or inspected."""


def _is_pe_assembly(data_prefix: bytes) -> bool:
    return data_prefix[:2] == b"MZ"


def is_package_filename(filename: str) -> bool:
    """Return whether ``filename`` names a resource package archive."""
    return filename.lower().endswith(".zip")


def is_release_filename(filename: str) -> bool:
    """Return whether ``filename`` is a safe published ruleset release file name."""
    return bool(FILE_PATTERN.fullmatch(filename)) and filename.lower().endswith((".dll", ".zip"))


def ruleset_release_file_cache_path(assembly_name: str, version: str, filename: str) -> Path:
    """Return the validated local cache path of a downloaded release file.

    Args:
        assembly_name: Expected assembly short name, e.g. ``osu.Game.Rulesets.Tau``.
        version: Registered ruleset version.
        filename: Safe base file name of the release file.

    Returns:
        Path: The absolute cache path for the release file.

    Raises:
        RulesetReleaseFileError: If any path component is not valid or the
            resulting path escapes the cache root.
    """
    if (
        not ASSEMBLY_PATTERN.fullmatch(assembly_name)
        or not VERSION_PATTERN.fullmatch(version)
        or not FILE_PATTERN.fullmatch(filename)
    ):
        raise RulesetReleaseFileError(f"Invalid ruleset release file path: {assembly_name}/{version}/{filename}")

    cache_root = Path(settings.ruleset_asset_cache_dir).resolve()
    full_path = os.path.normpath(str(cache_root / assembly_name / version / filename))
    if not full_path.startswith(f"{cache_root}{os.sep}"):
        raise RulesetReleaseFileError(f"Invalid cache path for {assembly_name}/{version}/{filename}")
    return Path(full_path)


class RulesetReleaseFileService:
    """Fetches published release files and extracts their main assembly MD5."""

    async def fetch_release_file(
        self,
        mode: GameMode,
        version: str,
        file_info: RulesetFileEntry,
        *,
        release_tag: str | None = None,
    ) -> Path:
        """Download a release file described by a manifest entry and verify its size and SHA-256.

        Args:
            mode: The custom game mode the file belongs to.
            version: The ruleset version.
            file_info: Manifest metadata of the file.
            release_tag: Release tag used in the download URL, defaulting to ``version``.

        Returns:
            Path: The verified local cache path.

        Raises:
            RulesetReleaseFileError: When the file name is invalid or the download
                fails size or SHA-256 verification.
        """
        assembly_name = ruleset_assembly_name(mode)
        if assembly_name is None or not ASSEMBLY_PATTERN.fullmatch(assembly_name):
            raise RulesetReleaseFileError(f"No assembly recorded for ruleset: {mode}")
        filename = file_info["filename"]
        if not is_release_filename(filename):
            raise RulesetReleaseFileError(f"Invalid ruleset release file name: {filename!r}")

        cache_path = ruleset_release_file_cache_path(assembly_name, version, filename)
        if await asyncio.to_thread(cache_path.is_file):
            return cache_path

        tag = release_tag or version
        url = (
            f"{settings.ruleset_release_download_base_url.rstrip('/')}/{quote(tag, safe='')}/{quote(filename, safe='')}"
        )
        await self._download_and_verify(
            url=url,
            cache_path=cache_path,
            expected_size=file_info["size"],
            expected_sha256=file_info["sha256sum"],
            description=f"{filename} for {mode}/{version}",
        )
        return cache_path

    def main_dll_md5(self, path: Path, *, mode: GameMode, version: str) -> str:
        """Return the MD5 hash of the main ruleset assembly in a release file.

        Args:
            path: Path of the verified release file (resource package zip or standalone DLL).
            mode: The custom game mode the file belongs to.
            version: The ruleset version the file was published for.

        Returns:
            str: Hex MD5 hash of the main ruleset assembly.

        Raises:
            RulesetReleaseFileError: When the mode has no known assembly name or the
                file does not contain a valid main ruleset assembly.
        """
        assembly_name = ruleset_assembly_name(mode)
        if assembly_name is None or not ASSEMBLY_PATTERN.fullmatch(assembly_name):
            raise RulesetReleaseFileError(f"No assembly recorded for ruleset: {mode}")
        if is_package_filename(path.name):
            return _package_main_assembly_md5(path, assembly_name=assembly_name, version=version)
        return _dll_file_md5(path)

    async def _download_and_verify(
        self,
        *,
        url: str,
        cache_path: Path,
        expected_size: int,
        expected_sha256: str,
        description: str,
    ) -> None:
        temporary_path = cache_path.with_name(f".{uuid.uuid4().hex}.tmp")
        headers = {"Accept": "application/octet-stream"}
        if settings.ruleset_github_token:
            headers["Authorization"] = f"Bearer {settings.ruleset_github_token}"

        sha256_digest = hashlib.sha256()
        size = 0

        try:
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            async with (
                httpx.AsyncClient(
                    follow_redirects=True,
                    timeout=settings.ruleset_request_timeout_seconds,
                    headers=headers,
                ) as client,
                client.stream("GET", url) as response,
            ):
                if response.status_code == httpx.codes.NOT_FOUND:
                    raise RulesetReleaseFileError(f"Release host does not provide {description}")
                response.raise_for_status()

                content_length = response.headers.get("content-length")
                if content_length is not None and content_length.isdigit() and int(content_length) > MAX_ASSET_SIZE:
                    raise RulesetReleaseFileError(f"Release file {description} exceeds {MAX_ASSET_SIZE} bytes")

                with temporary_path.open("wb") as file:
                    async for chunk in response.aiter_bytes(CHUNK_SIZE):
                        size += len(chunk)
                        if size > MAX_ASSET_SIZE:
                            raise RulesetReleaseFileError(f"Release file {description} exceeds {MAX_ASSET_SIZE} bytes")
                        if size > expected_size:
                            raise RulesetReleaseFileError(
                                f"Release file {description} exceeds the published size of {expected_size} bytes"
                            )
                        sha256_digest.update(chunk)
                        file.write(chunk)

            if size != expected_size:
                raise RulesetReleaseFileError(f"Size mismatch for {description}: expected {expected_size}, got {size}")
            if sha256_digest.hexdigest() != expected_sha256.lower():
                raise RulesetReleaseFileError(
                    f"SHA-256 mismatch for {description}: expected {expected_sha256}, got {sha256_digest.hexdigest()}"
                )

            temporary_path.replace(cache_path)
            logger.info(f"Cached ruleset release file {description} ({size} bytes)")
        except RulesetReleaseFileError:
            raise
        except (httpx.HTTPError, OSError) as exc:
            raise RulesetReleaseFileError(f"Failed to fetch {url}: {exc}") from exc
        finally:
            temporary_path.unlink(missing_ok=True)


def _package_main_assembly_md5(path: Path, *, assembly_name: str, version: str) -> str:
    """Hash the main ruleset assembly stored inside a resource package archive."""
    main_path = f"{assembly_name}.dll"
    try:
        with zipfile.ZipFile(path) as archive:
            try:
                info = archive.getinfo(main_path)
            except KeyError as exc:
                raise RulesetReleaseFileError(
                    f"Resource package for {assembly_name}/{version} has no {main_path}"
                ) from exc
            if info.file_size <= 0 or info.file_size > MAX_ASSET_SIZE:
                raise RulesetReleaseFileError(
                    f"Resource package main assembly for {assembly_name}/{version} has an invalid size"
                )

            md5 = hashlib.md5(usedforsecurity=False)
            prefix = b""
            total = 0
            with archive.open(info) as file:
                while chunk := file.read(CHUNK_SIZE):
                    total += len(chunk)
                    if total > MAX_ASSET_SIZE:
                        raise RulesetReleaseFileError(
                            f"Resource package main assembly for {assembly_name}/{version} is too large"
                        )
                    if len(prefix) < 2:
                        prefix += chunk[: 2 - len(prefix)]
                    md5.update(chunk)
    except RulesetReleaseFileError:
        raise
    except (zipfile.BadZipFile, OSError, RuntimeError) as exc:
        raise RulesetReleaseFileError(f"Cannot read resource package for {assembly_name}/{version}: {exc}") from exc

    if total != info.file_size:
        raise RulesetReleaseFileError(f"Resource package main assembly for {assembly_name}/{version} is truncated")
    if not _is_pe_assembly(prefix):
        raise RulesetReleaseFileError(
            f"Resource package main assembly for {assembly_name}/{version} is not a PE assembly"
        )
    return md5.hexdigest()


def _dll_file_md5(path: Path) -> str:
    """Validate a standalone ruleset assembly and return its MD5 hash."""
    try:
        size = path.stat().st_size
        if size <= 0 or size > MAX_ASSET_SIZE:
            raise RulesetReleaseFileError(f"Invalid ruleset assembly size for {path.name}")
        md5 = hashlib.md5(usedforsecurity=False)
        prefix = b""
        with path.open("rb") as file:
            while chunk := file.read(CHUNK_SIZE):
                if len(prefix) < 2:
                    prefix += chunk[: 2 - len(prefix)]
                md5.update(chunk)
    except RulesetReleaseFileError:
        raise
    except OSError as exc:
        raise RulesetReleaseFileError(f"Could not read ruleset assembly {path.name}: {exc}") from exc

    if not _is_pe_assembly(prefix):
        raise RulesetReleaseFileError(f"Ruleset assembly {path.name} is not a PE assembly")
    return md5.hexdigest()


ruleset_release_file_service = RulesetReleaseFileService()
