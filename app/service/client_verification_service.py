"""Service for verifying client versions against known valid versions."""

import asyncio
import contextlib
import json
import time

from app.config import settings
from app.helpers import bg_tasks
from app.log import logger
from app.models.version import VersionCheckResult, VersionList
from app.path import CONFIG_DIR

import aiofiles
import httpx
from httpx import AsyncClient

HASHES_DIR = CONFIG_DIR / "client_versions.json"
TEMP_HASHES_DIR = CONFIG_DIR / "client_versions.json.tmp"
MAX_TRACKED_UNKNOWN_HASHES = 1024
REQUEST_TIMEOUT_SECONDS = 5.0


class ClientVerificationService:
    """A service to verify client versions against known valid versions.

    Version lists are fetched from the configured URLs at startup and periodically,
    applied to memory immediately and persisted atomically to disk. An unknown hash
    schedules a rate-limited background refresh, so a newly published client build
    does not have to wait for the next scheduled poll and requests never block on it.

    Methods:
        init(): Load cached data and refresh from remote sources.
        refresh(): Fetch the latest version lists, apply them and persist them.
        load_from_disk(): Load version lists from the local JSON file.
        validate_client_version(client_version: str) -> VersionCheckResult: Validate a given client hash.
    """

    def __init__(self) -> None:
        self.original_version_lists: dict[str, list[VersionList]] = {}
        self.versions: dict[str, tuple[str, str, str]] = {}
        self._lock = asyncio.Lock()
        self._refresh_lock = asyncio.Lock()
        self._etags: dict[str, str] = {}
        self._last_refresh_attempt: float = 0.0
        self._unknown_first_seen: dict[str, float] = {}
        self._reported_unknown: set[str] = set()

    async def init(self) -> None:
        """Initialize the service from disk and refresh from remote sources."""
        await self.load_from_disk(first_load=True)
        if self.versions:
            # Keep serving cached data while refreshing in the background so startup
            # never depends on remote reachability.
            bg_tasks.add_task(self.refresh)
        elif not await self.refresh():
            logger.error(
                "Client version list is empty and could not be fetched at startup; "
                "score submissions will be rejected until a refresh succeeds"
            )

    async def refresh(self) -> bool:
        """Fetch the latest version lists from configured URLs.

        Failed sources keep their previously loaded data, and configured URLs that are
        no longer present are dropped. Memory is updated even if the disk write fails.

        Returns:
            bool: Whether at least one source returned usable data.
        """
        async with self._refresh_lock:
            return await self._refresh_locked()

    async def _refresh_locked(self) -> bool:
        self._last_refresh_attempt = time.monotonic()
        async with self._lock:
            previous = self.original_version_lists.copy()

        fetched: dict[str, list[VersionList]] = {}
        etags: dict[str, str] = {}
        any_success = False
        async with AsyncClient(follow_redirects=True) as client:
            results = await asyncio.gather(
                *(self._fetch_source(client, url, previous) for url in settings.client_version_urls)
            )
        for url, (data, etag, success) in zip(settings.client_version_urls, results, strict=True):
            if success:
                any_success = True
            if data:
                fetched[url] = data
            if etag:
                etags[url] = etag

        merged: dict[str, list[VersionList]] = {}
        for url in settings.client_version_urls:
            data = fetched.get(url) or previous.get(url)
            if data:
                merged[url] = data

        if not merged:
            logger.error("No client version list available from any configured URL; keeping existing data")
            return False

        self._etags = etags
        async with self._lock:
            self.original_version_lists = merged
            self.versions = self._build_versions(merged)
            total_hashes = len(self.versions)
        if merged != previous:
            await self._save_to_disk(merged)

        if any_success:
            logger.info(f"Client version list ready: {total_hashes} client hashes from {len(merged)} source(s)")
        else:
            logger.warning(f"All client version sources failed; keeping {total_hashes} previously loaded client hashes")
        return any_success

    async def _fetch_source(
        self,
        client: AsyncClient,
        url: str,
        previous: dict[str, list[VersionList]],
    ) -> tuple[list[VersionList] | None, str | None, bool]:
        headers: dict[str, str] = {}
        previous_etag = self._etags.get(url)
        if previous_etag:
            headers["If-None-Match"] = previous_etag
        try:
            resp = await client.get(url, timeout=REQUEST_TIMEOUT_SECONDS, headers=headers)
            if resp.status_code == 304:
                return previous.get(url), previous_etag, True
            resp.raise_for_status()
            data = resp.json()
            if not isinstance(data, list) or len(data) == 0:
                logger.warning(f"Client version list from {url} is empty or malformed")
                return None, None, False
            logger.info(f"Fetched client version list from {url}, total {len(data)} lists")
            return data, resp.headers.get("etag"), True
        except httpx.TimeoutException:
            logger.warning(f"Timeout when fetching client version list from {url}")
            return None, None, False
        except Exception as e:
            logger.warning(f"Failed to fetch client version list from {url}: {e}")
            return None, None, False

    async def _save_to_disk(self, lists: dict[str, list[VersionList]]) -> None:
        try:
            payload = json.dumps(lists).encode("utf-8")
            async with aiofiles.open(TEMP_HASHES_DIR, "wb") as f:
                await f.write(payload)
            TEMP_HASHES_DIR.replace(HASHES_DIR)
        except Exception as e:
            logger.error(f"Failed to persist client version list to disk: {e}")
            with contextlib.suppress(OSError):
                TEMP_HASHES_DIR.unlink(missing_ok=True)

    async def load_from_disk(self, first_load: bool = False) -> None:
        """Load version lists from the local JSON file.

        Previously loaded data is kept when the file is missing or malformed.
        """
        async with self._lock:
            if not HASHES_DIR.is_file():
                if not first_load:
                    logger.warning("Client version list file does not exist on disk")
                return
            try:
                async with aiofiles.open(HASHES_DIR, "rb") as f:
                    content = await f.read()
                data = json.loads(content.decode("utf-8"))
                if not isinstance(data, dict):
                    raise ValueError("expected a JSON object keyed by source URL")
                versions = self._build_versions(data)
                self.original_version_lists = data
                self.versions = versions
            except Exception as e:
                logger.exception(f"Failed to load client version list from disk: {e}")
                return
            if len(self.versions) == 0:
                logger.warning("Client version list is empty after loading from disk")
            else:
                logger.info(f"Loaded client version list from disk, total {len(self.versions)} client hashes")

    @staticmethod
    def _build_versions(lists: dict[str, list[VersionList]]) -> dict[str, tuple[str, str, str]]:
        versions: dict[str, tuple[str, str, str]] = {}
        for source, version_list_group in lists.items():
            if not isinstance(version_list_group, list):
                logger.error(f"Ignoring malformed client version list from {source}: expected a list")
                continue
            for version_list in version_list_group:
                try:
                    name = version_list["name"]
                    for version_info in version_list["versions"]:
                        version = version_info["version"]
                        for client_hash, os_name in version_info["hashes"].items():
                            versions[client_hash] = (name, version, os_name)
                except (KeyError, TypeError, AttributeError) as e:
                    logger.error(f"Skipping malformed client version entry from {source}: {e}")
        return versions

    async def validate_client_version(self, client_version: str) -> VersionCheckResult:
        """Validate a given client hash against the known versions.

        Unknown hashes schedule a rate-limited background refresh instead of blocking
        the request; once that refresh finishes, later requests accept the new build.

        Args:
            client_version (str): The client version hash to validate.

        Returns:
            VersionCheckResult: The result of the validation.
        """
        result = await self._lookup(client_version)
        if result:
            return result

        if not settings.check_client_version:
            return VersionCheckResult(is_valid=True)

        extra_version = settings.client_version_extra_hashes.get(client_version)
        if extra_version is not None:
            return VersionCheckResult(is_valid=True, version=extra_version)

        self._trigger_refresh_on_miss()
        return self._handle_unknown(client_version)

    async def _lookup(self, client_hash: str) -> VersionCheckResult | None:
        async with self._lock:
            found = self.versions.get(client_hash)
        if found is None:
            return None
        name, version, os_name = found
        return VersionCheckResult(is_valid=True, client_name=name, version=version, os=os_name)

    def _trigger_refresh_on_miss(self) -> None:
        cooldown = settings.client_version_refresh_cooldown_seconds
        if cooldown <= 0:
            return
        if self._refresh_lock.locked():
            return
        if time.monotonic() - self._last_refresh_attempt < cooldown:
            return
        # Claim the cooldown slot before scheduling so a burst of unknown requests
        # cannot queue multiple refreshes before the background task starts.
        self._last_refresh_attempt = time.monotonic()
        bg_tasks.add_task(self.refresh)

    def _handle_unknown(self, client_hash: str) -> VersionCheckResult:
        now = time.monotonic()
        first_seen = self._unknown_first_seen.get(client_hash)
        if first_seen is None:
            first_seen = now
            self._unknown_first_seen[client_hash] = first_seen
            self._prune_unknown(now)
        if client_hash not in self._reported_unknown:
            self._reported_unknown.add(client_hash)
            grace = settings.client_version_unknown_grace_seconds
            if grace > 0:
                logger.warning(
                    f"Unregistered client version hash received: {client_hash} (grace window {grace}s active)"
                )
            else:
                logger.warning(f"Unregistered client version hash received: {client_hash}")
        grace = settings.client_version_unknown_grace_seconds
        if grace > 0 and now - first_seen < grace:
            return VersionCheckResult(is_valid=True)
        return VersionCheckResult(is_valid=False)

    def _prune_unknown(self, now: float) -> None:
        if len(self._unknown_first_seen) <= MAX_TRACKED_UNKNOWN_HASHES:
            return
        retention = max(settings.client_version_unknown_grace_seconds, 3600)
        cutoff = now - retention
        self._unknown_first_seen = {
            client_hash: seen for client_hash, seen in self._unknown_first_seen.items() if seen >= cutoff
        }
        if len(self._unknown_first_seen) > MAX_TRACKED_UNKNOWN_HASHES:
            recent = sorted(self._unknown_first_seen.items(), key=lambda item: item[1])[
                -MAX_TRACKED_UNKNOWN_HASHES // 2 :
            ]
            self._unknown_first_seen = dict(recent)
        self._reported_unknown.intersection_update(self._unknown_first_seen)


_client_verification_service: ClientVerificationService | None = None


def get_client_verification_service() -> ClientVerificationService:
    """Get the singleton instance of ClientVerificationService.

    Returns:
        ClientVerificationService: The singleton instance.
    """
    global _client_verification_service
    if _client_verification_service is None:
        _client_verification_service = ClientVerificationService()
    return _client_verification_service


async def init_client_verification_service() -> None:
    """Initialize the ClientVerificationService singleton."""
    service = get_client_verification_service()
    logger.info("Initializing ClientVerificationService...")
    await service.init()
