"""Ruleset DLL and resource package serving with an on-disk cache.

Clients download custom ruleset builds from stable, immutable URLs served by this
server instead of reaching GitHub directly. The first request for an asset fetches
it from the configured release mirror, verifies it against the hashes recorded in
``static/custom_ruleset_version_hash.json`` (and the manifest inside a resource
package) and only then caches it on disk.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
import hashlib
import json
import os
from pathlib import Path
import re
from typing import Any, Literal, NoReturn, cast
from urllib.parse import quote
import uuid
import zipfile

from app.config import settings
from app.log import service_logger
from app.models.score import (
    RULESETS_VERSION_HASH,
    GameMode,
    VersionPackageEntry,
    ruleset_assembly_name,
    ruleset_package_info,
)

import httpx

logger = service_logger("RulesetAssets")

AssetKind = Literal["dll", "package"]

# Upper bound of any single asset, also enforced while streaming the download.
MAX_ASSET_SIZE = 64 * 1024 * 1024
MAX_MANIFEST_SIZE = 1024 * 1024
CHUNK_SIZE = 64 * 1024

MANIFEST_NAME = "manifest.json"
PACKAGE_SCHEMA_VERSION = 1
CULTURE_PATTERN = re.compile(r"^[A-Za-z0-9]+(?:[-_][A-Za-z0-9]+)*$")
VERSION_PATTERN = re.compile(r"^[A-Za-z0-9._+-]+$")
ASSEMBLY_PATTERN = re.compile(r"^[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*$")


class RulesetAssetNotFoundError(Exception):
    """The request does not map to a published ruleset asset."""


class RulesetAssetUnavailableError(Exception):
    """The asset could not be fetched or did not pass integrity validation."""


def _is_pe_assembly(data_prefix: bytes) -> bool:
    return data_prefix[:2] == b"MZ"


class RulesetAssetService:
    """Serves verified ruleset assets, caching them on local disk."""

    def __init__(self) -> None:
        self._locks: dict[str, asyncio.Lock] = {}
        self._locks_guard = asyncio.Lock()

    async def _lock_for(self, key: str) -> asyncio.Lock:
        async with self._locks_guard:
            lock = self._locks.get(key)
            if lock is None:
                lock = asyncio.Lock()
                self._locks[key] = lock
            return lock

    def _cache_path(self, assembly_name: str, version: str, asset_name: str) -> Path:
        cache_root = Path(settings.ruleset_asset_cache_dir).resolve()
        full_path = os.path.normpath(str(cache_root / assembly_name / version / asset_name))
        if not full_path.startswith(f"{cache_root}{os.sep}"):
            raise RulesetAssetNotFoundError(f"Invalid cache path for {assembly_name}/{version}")
        return Path(full_path)

    async def get_asset(self, mode: GameMode, version: str, kind: AssetKind) -> Path:
        """Return the local path of a verified ruleset asset.

        Args:
            mode: The custom game mode the asset belongs to.
            version: The registered ruleset version.
            kind: Either the main assembly (`dll`) or the resource package (`package`).

        Returns:
            Path: Path of the verified asset in the local cache.

        Raises:
            RulesetAssetNotFoundError: When the mode, version or asset kind is not
                published.
            RulesetAssetUnavailableError: When the upstream cannot be reached or the
                asset fails integrity validation.
        """
        entry = RULESETS_VERSION_HASH.get(mode)
        if entry is None or not VERSION_PATTERN.fullmatch(version):
            raise RulesetAssetNotFoundError(f"Unknown ruleset mode or version: {mode}/{version}")

        versions = entry.get("versions", {})
        expected_md5 = versions.get(version)
        if expected_md5 is None:
            raise RulesetAssetNotFoundError(f"Unknown ruleset version: {mode}/{version}")

        assembly_name = ruleset_assembly_name(mode)
        if assembly_name is None or not ASSEMBLY_PATTERN.fullmatch(assembly_name):
            raise RulesetAssetNotFoundError(f"No assembly recorded for ruleset: {mode}")

        package_info: VersionPackageEntry | None = None
        if kind == "dll":
            asset_name = f"{assembly_name}.dll"
        else:
            package_info = ruleset_package_info(mode, version)
            if package_info is None:
                raise RulesetAssetNotFoundError(f"No resource package recorded for: {mode}/{version}")
            asset_name = f"{assembly_name}-{version}.zip"

        cache_path = self._cache_path(assembly_name, version, asset_name)
        if cache_path.is_file():
            return cache_path

        async with await self._lock_for(str(cache_path)):
            if cache_path.is_file():
                return cache_path

            await self._download_and_verify(
                mode=mode,
                assembly_name=assembly_name,
                version=version,
                kind=kind,
                asset_name=asset_name,
                expected_md5=expected_md5,
                package_info=package_info,
                cache_path=cache_path,
            )
            return cache_path

    async def _download_and_verify(
        self,
        *,
        mode: GameMode,
        assembly_name: str,
        version: str,
        kind: AssetKind,
        asset_name: str,
        expected_md5: str,
        package_info: VersionPackageEntry | None,
        cache_path: Path,
    ) -> None:
        upstream_base = settings.ruleset_upstream_download_base_url.rstrip("/")
        url = f"{upstream_base}/{quote(version, safe='')}/{quote(asset_name, safe='')}"

        temporary_path = cache_path.with_name(f".{uuid.uuid4().hex}.tmp")
        headers = {"Accept": "application/octet-stream"}
        if settings.ruleset_github_token:
            headers["Authorization"] = f"Bearer {settings.ruleset_github_token}"

        md5_digest = hashlib.md5(usedforsecurity=False)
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
                    raise RulesetAssetNotFoundError(f"Upstream does not provide {asset_name} for {version}")
                response.raise_for_status()

                content_length = response.headers.get("content-length")
                if content_length is not None and content_length.isdigit() and int(content_length) > MAX_ASSET_SIZE:
                    raise RulesetAssetUnavailableError(f"Upstream {asset_name} exceeds {MAX_ASSET_SIZE} bytes")

                with temporary_path.open("wb") as file:
                    async for chunk in response.aiter_bytes(CHUNK_SIZE):
                        size += len(chunk)
                        if size > MAX_ASSET_SIZE:
                            raise RulesetAssetUnavailableError(f"Upstream {asset_name} exceeds {MAX_ASSET_SIZE} bytes")
                        md5_digest.update(chunk)
                        sha256_digest.update(chunk)
                        file.write(chunk)

            if kind == "dll":
                if md5_digest.hexdigest() != expected_md5.lower():
                    raise RulesetAssetUnavailableError(
                        f"Main assembly hash mismatch for {assembly_name}/{version}: "
                        f"expected {expected_md5}, got {md5_digest.hexdigest()}"
                    )
            else:
                if package_info is not None:
                    expected_size = package_info.get("size")
                    expected_sha256 = package_info.get("sha256")
                    if expected_size is not None and size != expected_size:
                        raise RulesetAssetUnavailableError(
                            f"Resource package size mismatch for {assembly_name}/{version}: "
                            f"expected {expected_size}, got {size}"
                        )
                    if expected_sha256 is not None and sha256_digest.hexdigest() != expected_sha256.lower():
                        raise RulesetAssetUnavailableError(
                            f"Resource package hash mismatch for {assembly_name}/{version}: "
                            f"expected {expected_sha256}, got {sha256_digest.hexdigest()}"
                        )
                _validate_package_archive(
                    temporary_path,
                    mode=mode,
                    assembly_name=assembly_name,
                    version=version,
                    expected_md5=expected_md5,
                )

            temporary_path.replace(cache_path)
            logger.info(f"Cached ruleset {kind} {assembly_name}/{version} ({size} bytes)")
        except RulesetAssetNotFoundError:
            raise
        except RulesetAssetUnavailableError:
            raise
        except (httpx.HTTPError, OSError) as exc:
            raise RulesetAssetUnavailableError(f"Failed to fetch {url}: {exc}") from exc
        finally:
            temporary_path.unlink(missing_ok=True)


def _validate_package_archive(
    path: Path,
    *,
    mode: GameMode,
    assembly_name: str,
    version: str,
    expected_md5: str,
) -> None:
    """Validate a downloaded resource package against its manifest and version hash.

    Args:
        path: Path of the downloaded zip archive.
        mode: The ruleset mode the package is published for.
        assembly_name: Expected assembly short name.
        version: Expected ruleset version.
        expected_md5: Expected MD5 hash of the main assembly.

    Raises:
        RulesetAssetUnavailableError: If the archive layout, manifest or file
            hashes do not match.
    """

    def fail(reason: str) -> NoReturn:
        raise RulesetAssetUnavailableError(f"Invalid resource package for {assembly_name}/{version}: {reason}")

    try:
        with zipfile.ZipFile(path) as archive:
            names = [info.filename for info in archive.infolist()]
            _check_archive_entry_names(names, fail)
            manifest = _read_package_manifest(
                archive,
                mode=mode,
                assembly_name=assembly_name,
                version=version,
                fail=fail,
            )
            expected_files = _collect_package_files(manifest, assembly_name=assembly_name, fail=fail)
            expected_names = {MANIFEST_NAME, *expected_files}
            if set(names) != expected_names:
                unexpected = sorted(set(names) - expected_names)
                missing = sorted(expected_names - set(names))
                fail(f"archive entries mismatch (unexpected={unexpected}, missing={missing})")
            _verify_package_files(
                archive,
                expected_files,
                main_path=f"{assembly_name}.dll",
                expected_md5=expected_md5,
                fail=fail,
            )
    except RulesetAssetUnavailableError:
        raise
    except (zipfile.BadZipFile, OSError, RuntimeError) as exc:
        fail(f"cannot read archive ({exc})")


def _check_archive_entry_names(names: list[str], fail: Callable[[str], NoReturn]) -> None:
    if len(set(names)) != len(names):
        fail("duplicate archive entries")
    if MANIFEST_NAME not in names:
        fail("missing manifest.json")


def _read_package_manifest(
    archive: zipfile.ZipFile,
    *,
    mode: GameMode,
    assembly_name: str,
    version: str,
    fail: Callable[[str], NoReturn],
) -> dict[str, Any]:
    manifest_info = archive.getinfo(MANIFEST_NAME)
    if manifest_info.file_size > MAX_MANIFEST_SIZE:
        fail("manifest.json is too large")
    try:
        raw_manifest: Any = json.loads(archive.read(manifest_info).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        fail(f"manifest.json is not valid JSON ({exc})")

    if not isinstance(raw_manifest, dict):
        fail("manifest.json is not an object")
    manifest = cast(dict[str, Any], raw_manifest)
    if manifest.get("schemaVersion") != PACKAGE_SCHEMA_VERSION:
        fail(f"unsupported schemaVersion {manifest.get('schemaVersion')!r}")
    if manifest.get("assemblyName") != assembly_name:
        fail(f"assemblyName {manifest.get('assemblyName')!r} does not match {assembly_name!r}")
    if manifest.get("version") != version:
        fail(f"version {manifest.get('version')!r} does not match {version!r}")

    ruleset_id = manifest.get("rulesetId")
    if ruleset_id is not None and (not isinstance(ruleset_id, str) or ruleset_id.casefold() != str(mode).casefold()):
        fail(f"rulesetId {ruleset_id!r} does not match {str(mode)!r}")
    return manifest


def _collect_package_files(
    manifest: dict[str, Any],
    *,
    assembly_name: str,
    fail: Callable[[str], NoReturn],
) -> dict[str, tuple[int, str]]:
    main_assembly = manifest.get("mainAssembly")
    main_path = f"{assembly_name}.dll"
    if not isinstance(main_assembly, dict):
        fail("missing mainAssembly")
    if main_assembly.get("path") != main_path:
        fail(f"mainAssembly.path {main_assembly.get('path')!r} is not {main_path!r}")

    resources = manifest.get("resources", [])
    if not isinstance(resources, list):
        fail("resources is not a list")

    expected_files: dict[str, tuple[int, str]] = {main_path: _package_file_entry(main_assembly, main_path, fail)}
    seen_cultures: set[str] = set()
    for resource in resources:
        _add_resource_file(
            resource,
            assembly_name=assembly_name,
            seen_cultures=seen_cultures,
            expected_files=expected_files,
            fail=fail,
        )
    return expected_files


def _add_resource_file(
    resource: Any,
    *,
    assembly_name: str,
    seen_cultures: set[str],
    expected_files: dict[str, tuple[int, str]],
    fail: Callable[[str], NoReturn],
) -> None:
    if not isinstance(resource, dict):
        fail("resource entry is not an object")
    culture = resource.get("culture")
    if not isinstance(culture, str) or not CULTURE_PATTERN.fullmatch(culture):
        fail(f"invalid culture {culture!r}")
    if culture.casefold() in seen_cultures:
        fail(f"duplicate culture {culture!r}")
    seen_cultures.add(culture.casefold())

    resource_path = f"{culture}/{assembly_name}.resources.dll"
    if resource.get("path") != resource_path:
        fail(f"resource path {resource.get('path')!r} is not {resource_path!r}")
    expected_files[resource_path] = _package_file_entry(resource, resource_path, fail)


def _verify_package_files(
    archive: zipfile.ZipFile,
    expected_files: dict[str, tuple[int, str]],
    *,
    main_path: str,
    expected_md5: str,
    fail: Callable[[str], NoReturn],
) -> None:
    for entry_path, (expected_size, expected_sha256) in expected_files.items():
        _verify_package_file(
            archive,
            entry_path,
            expected_size,
            expected_sha256,
            check_md5=entry_path == main_path,
            expected_md5=expected_md5,
            fail=fail,
        )


def _verify_package_file(
    archive: zipfile.ZipFile,
    entry_path: str,
    expected_size: int,
    expected_sha256: str,
    *,
    check_md5: bool,
    expected_md5: str,
    fail: Callable[[str], NoReturn],
) -> None:
    info = archive.getinfo(entry_path)
    if info.file_size != expected_size:
        fail(f"{entry_path} size {info.file_size} != {expected_size}")
    if info.file_size > MAX_ASSET_SIZE:
        fail(f"{entry_path} is too large")

    sha256 = hashlib.sha256()
    md5 = hashlib.md5(usedforsecurity=False)
    total = 0
    prefix = b""
    with archive.open(info) as file:
        while chunk := file.read(CHUNK_SIZE):
            total += len(chunk)
            if total > expected_size:
                fail(f"{entry_path} is larger than declared")
            if len(prefix) < 2:
                prefix += chunk[: 2 - len(prefix)]
            sha256.update(chunk)
            md5.update(chunk)

    if total != expected_size:
        fail(f"{entry_path} is truncated")
    if not _is_pe_assembly(prefix):
        fail(f"{entry_path} is not a PE assembly")
    if sha256.hexdigest() != expected_sha256.lower():
        fail(f"{entry_path} SHA-256 mismatch")
    if check_md5 and md5.hexdigest() != expected_md5.lower():
        fail("main assembly MD5 does not match the registered version hash")


def _package_file_entry(entry: dict[str, Any], path: str, fail: Callable[[str], NoReturn]) -> tuple[int, str]:
    size = entry.get("size")
    sha256 = entry.get("sha256")
    if not isinstance(size, int) or isinstance(size, bool) or size <= 0:
        fail(f"{path} has an invalid size")
    if not isinstance(sha256, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", sha256):
        fail(f"{path} has an invalid sha256")
    return size, sha256


ruleset_asset_service = RulesetAssetService()
