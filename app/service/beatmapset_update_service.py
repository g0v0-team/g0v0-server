"""Beatmapset update service.

Handles synchronization of beatmapset data with official osu! API,
including tracking map changes, status updates, and scheduled syncs.
"""

import datetime
from datetime import timedelta
from enum import Enum
import math
import random
from typing import TYPE_CHECKING, NamedTuple, cast

from app.config import OldScoreProcessingMode, settings
from app.database.beatmap import Beatmap, BeatmapDict
from app.database.beatmap_sync import BeatmapSync, SavedBeatmapMeta
from app.database.beatmapset import Beatmapset, BeatmapsetDict
from app.database.score import Score, build_total_score_best_scores, rebuild_ranked_score_statistics
from app.database.statistics import UserStatistics
from app.database.total_score_best_scores import TotalScoreBestScore
from app.dependencies.database import get_redis, with_db
from app.dependencies.storage import get_storage_service
from app.helpers import bg_tasks, utcnow
from app.log import logger
from app.models.beatmap import BeatmapRankStatus
from app.models.score import GameMode

from .beatmapset_cache_service import get_beatmapset_cache_service
from .verification_service import lock_user

from httpx import HTTPError, HTTPStatusError
from sqlalchemy.orm import selectinload
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

if TYPE_CHECKING:
    from app.fetcher import Fetcher


class BeatmapChangeType(Enum):
    MAP_UPDATED = "map_updated"
    MAP_DELETED = "map_deleted"
    MAP_ADDED = "map_added"
    STATUS_CHANGED = "status_changed"


async def _lock_beatmap_for_score_cleanup(session: AsyncSession, beatmap_id: int) -> Beatmap | None:
    """Lock score owners before the map, then re-read the set under the map lock."""

    owners_query = select(Score.user_id).where(Score.beatmap_id == beatmap_id)
    owner_ids = set((await session.exec(owners_query.distinct())).all())
    # The initial discovery query must not pin a repeatable-read snapshot.
    await session.rollback()

    while True:
        for user_id in sorted(owner_ids):
            await lock_user(session, user_id)

        beatmap = await session.get(Beatmap, beatmap_id, with_for_update=True, populate_existing=True)
        if beatmap is None:
            return None

        # This is the first consistent read after the rollback and locking reads.
        # The map row lock prevents new score inserts (the beatmap FK), and
        # a fresh snapshot sees any owners that arrived during lock acquisition.
        # Do not lock their score rows before acquiring their user locks.
        current_owners = set((await session.exec(owners_query.distinct())).all())
        if current_owners <= owner_ids:
            return beatmap
        owner_ids.update(current_owners)
        await session.rollback()


async def _reconcile_status_change(
    session: AsyncSession, beatmap: Beatmap, *, was_ranked: bool, had_leaderboard: bool
) -> None:
    """Reconcile the current revision after a status change under the score-owner locks."""
    ranked = beatmap.deleted_at is None and (beatmap.beatmap_status.ranked() or settings.enable_all_beatmap_pp)
    has_leaderboard = beatmap.deleted_at is None and (
        beatmap.beatmap_status.has_leaderboard() or settings.enable_all_beatmap_leaderboard
    )
    if ranked == was_ranked and has_leaderboard == had_leaderboard:
        return
    current_scores = (
        await session.exec(
            select(Score)
            .where(
                Score.beatmap_id == beatmap.id,
                Score.map_md5 == beatmap.checksum,
                col(Score.processed).is_(True),
                col(Score.passed).is_(True),
            )
            .options(selectinload(Score.beatmap))
        )
    ).all()

    if has_leaderboard != had_leaderboard:
        # Plays made while no public board existed can become eligible on promotion.
        # Retain unchanged rows rather than deleting and reinserting their primary keys.
        desired = (
            {best.score_id: best for best in build_total_score_best_scores(current_scores)} if has_leaderboard else {}
        )
        existing = (
            await session.exec(select(TotalScoreBestScore).where(TotalScoreBestScore.beatmap_id == beatmap.id))
        ).all()
        for best in existing:
            if best.score_id in desired:
                del desired[best.score_id]
            else:
                await session.delete(best)
        session.add_all(list(desired.values()))

    if ranked != was_ranked:
        owners = {(score.user_id, score.gamemode) for score in current_scores if score.score_version is None}
        for user_id, mode in sorted(owners):
            statistics = await session.get(UserStatistics, (user_id, mode))
            if statistics is None:
                continue
            query = (
                select(Score)
                .join(Beatmap, col(Beatmap.id) == Score.beatmap_id)
                .where(
                    Score.user_id == user_id,
                    Score.gamemode == mode,
                    col(Score.processed).is_(True),
                    col(Score.passed).is_(True),
                    Score.map_md5 == Beatmap.checksum,
                    col(Beatmap.deleted_at).is_(None),
                    Score.score_version_query() == "",
                )
                .options(selectinload(Score.beatmap))
            )
            if not settings.enable_all_beatmap_pp:
                query = query.where(col(Beatmap.beatmap_status).in_([s for s in BeatmapRankStatus if s.ranked()]))
            # Rebuild ranked aggregates from source plays so stale contributions from
            # previous status changes cannot be subtracted from unrelated maps.
            rebuild_ranked_score_statistics(statistics, (await session.exec(query)).all())


class BeatmapsetChangeType(Enum):
    STATUS_CHANGED = "status_changed"
    HYPE_CHANGED = "hype_changed"
    NOMINATIONS_CHANGED = "nominations_changed"
    RANKED_DATE_CHANGED = "ranked_date_changed"
    PLAYCOUNT_CHANGED = "playcount_changed"


class ChangedBeatmap(NamedTuple):
    beatmap_id: int
    type: BeatmapChangeType


BASE = 1200
TAU = 3600
JITTER_MIN = -30
JITTER_MAX = 30
MIN_DELTA = 1200
GROWTH = 2.0
GRAVEYARD_DOUBLING_PERIOD_DAYS = 30
GRAVEYARD_MAX_DAYS = 365
STATUS_FACTOR: dict[BeatmapRankStatus, float] = {
    BeatmapRankStatus.WIP: 0.5,
    BeatmapRankStatus.PENDING: 0.5,
    BeatmapRankStatus.GRAVEYARD: 1,
}
SCHEDULER_INTERVAL_MINUTES = 2


class EnsuredBeatmap(BeatmapDict):
    checksum: str
    ranked: int


class EnsuredBeatmapset(BeatmapsetDict):
    ranked: int
    ranked_date: datetime.datetime
    last_updated: datetime.datetime
    play_count: int
    beatmaps: list[EnsuredBeatmap]


class ProcessingBeatmapset:
    def __init__(self, beatmapset: EnsuredBeatmapset, record: BeatmapSync) -> None:
        self.beatmapset = beatmapset
        self.status = BeatmapRankStatus(self.beatmapset["ranked"])
        self.record = record

    def calculate_next_sync_time(
        self,
    ) -> timedelta | None:
        if self.status.ranked():
            return None

        now = utcnow()
        if self.status == BeatmapRankStatus.QUALIFIED:
            assert self.beatmapset["ranked_date"] is not None, "ranked_date should not be None for qualified maps"
            time_to_ranked = (self.beatmapset["ranked_date"] + timedelta(days=7) - now).total_seconds()
            baseline = max(MIN_DELTA, time_to_ranked / 2)
            next_delta = max(MIN_DELTA, baseline)
        elif self.status in {BeatmapRankStatus.WIP, BeatmapRankStatus.PENDING}:
            seconds_since_update = (now - self.beatmapset["last_updated"]).total_seconds()
            factor_update = max(1.0, seconds_since_update / TAU)
            factor_play = 1.0 + math.log(1.0 + self.beatmapset["play_count"])
            status_factor = STATUS_FACTOR[self.status]
            baseline = BASE * factor_play / factor_update * status_factor
            next_delta = max(MIN_DELTA, baseline * (GROWTH ** (self.record.consecutive_no_change + 1)))
        elif self.status == BeatmapRankStatus.GRAVEYARD:
            days_since_update = (now - self.beatmapset["last_updated"]).days
            doubling_periods = days_since_update / GRAVEYARD_DOUBLING_PERIOD_DAYS
            delta = MIN_DELTA * (2**doubling_periods)
            max_seconds = GRAVEYARD_MAX_DAYS * 86400
            next_delta = min(max_seconds, delta)
        else:
            next_delta = MIN_DELTA

        if next_delta > 86400:
            minor = round(next_delta / 10)
            jitter = timedelta(seconds=random.randint(-minor, minor))
        else:
            jitter = timedelta(minutes=random.randint(JITTER_MIN, JITTER_MAX))
        return timedelta(seconds=next_delta) + jitter

    @property
    def beatmapset_changed(self) -> bool:
        return self.record.beatmap_status != BeatmapRankStatus(self.beatmapset["ranked"])

    @property
    def changed_beatmaps(self) -> list[ChangedBeatmap]:
        changed_beatmaps = []
        for bm in self.beatmapset["beatmaps"]:
            saved = next((s for s in self.record.beatmaps if s["beatmap_id"] == bm["id"]), None)
            if not saved or saved["is_deleted"]:
                changed_beatmaps.append(ChangedBeatmap(bm["id"], BeatmapChangeType.MAP_ADDED))
            elif saved["md5"] != bm["checksum"]:
                changed_beatmaps.append(ChangedBeatmap(bm["id"], BeatmapChangeType.MAP_UPDATED))
            elif saved["beatmap_status"] != BeatmapRankStatus(bm["ranked"]):
                changed_beatmaps.append(ChangedBeatmap(bm["id"], BeatmapChangeType.STATUS_CHANGED))
        for saved in self.record.beatmaps:
            if (
                not any(bm["id"] == saved["beatmap_id"] for bm in self.beatmapset["beatmaps"])
                and not saved["is_deleted"]
            ):
                changed_beatmaps.append(ChangedBeatmap(saved["beatmap_id"], BeatmapChangeType.MAP_DELETED))
        return changed_beatmaps


class BeatmapsetUpdateService:
    def __init__(self, fetcher: "Fetcher"):
        self.fetcher = fetcher
        self._adding_missing = False

    async def add_missing_beatmapset(self, beatmapset_id: int, immediate: bool = False) -> bool:
        beatmapset = await self.fetcher.get_beatmapset(beatmapset_id)
        if immediate:
            await self._sync_immediately(cast(EnsuredBeatmapset, beatmapset))
            logger.debug(f"triggered immediate sync for beatmapset {beatmapset_id} ")
            return True
        await self.add(beatmapset)
        logger.debug(f"added missing beatmapset {beatmapset_id} ")
        return True

    async def add_missing_beatmapsets(self):
        if self._adding_missing:
            return
        self._adding_missing = True
        async with with_db() as session:
            missings = await session.exec(
                select(Beatmapset.id)
                .where(
                    col(Beatmapset.beatmap_status).in_(
                        [
                            BeatmapRankStatus.WIP,
                            BeatmapRankStatus.PENDING,
                            BeatmapRankStatus.GRAVEYARD,
                            BeatmapRankStatus.QUALIFIED,
                        ]
                    ),
                    col(Beatmapset.id).notin_(select(BeatmapSync.beatmapset_id)),
                )
                .order_by(col(Beatmapset.last_updated).desc())
            )
            total = 0
            for missing in missings:
                try:
                    if await self.add_missing_beatmapset(missing):
                        total += 1
                except HTTPStatusError as e:
                    if e.response.status_code == 404:
                        logger.opt(colors=True).warning(f"beatmapset {missing} not found (404), skipping")

                        session.add(
                            BeatmapSync(
                                beatmapset_id=missing,
                                beatmap_status=BeatmapRankStatus.GRAVEYARD,
                                next_sync_time=datetime.datetime(year=6000, month=1, day=1),
                                beatmaps=[],
                            )
                        )
                    else:
                        logger.error(f"failed to add missing beatmapset {missing}: [{e.__class__.__name__}] {e}")
                except Exception as e:
                    logger.error(f"failed to add missing beatmapset {missing}: {e}")
            if total > 0:
                logger.opt(colors=True).info(f"added {total} missing beatmapset")
            await session.commit()
        self._adding_missing = False

    async def add(self, set: BeatmapsetDict, calculate_next_sync: bool = True):
        beatmapset = cast(EnsuredBeatmapset, set)
        async with with_db() as session:
            beatmapset_id = beatmapset["id"]
            sync_record = await session.get(BeatmapSync, beatmapset_id)
            if not sync_record:
                database_beatmapset = await session.get(Beatmapset, beatmapset_id)
                if database_beatmapset:
                    status = BeatmapRankStatus(database_beatmapset.beatmap_status)
                    await database_beatmapset.awaitable_attrs.beatmaps
                    beatmaps = [
                        SavedBeatmapMeta(
                            beatmap_id=bm.id,
                            md5=bm.checksum,
                            is_deleted=False,
                            beatmap_status=BeatmapRankStatus(bm.beatmap_status),
                        )
                        for bm in database_beatmapset.beatmaps
                    ]
                else:
                    ranked = beatmapset.get("ranked")
                    if ranked is None:
                        raise ValueError("ranked field is required")
                    status = BeatmapRankStatus(ranked)
                    beatmap_list = beatmapset.get("beatmaps", [])
                    beatmaps = []
                    for bm in beatmap_list:
                        bm_id = bm.get("id")
                        checksum = bm.get("checksum")
                        ranked = bm.get("ranked")
                        if bm_id is None or checksum is None or ranked is None:
                            continue
                        beatmaps.append(
                            SavedBeatmapMeta(
                                beatmap_id=bm_id,
                                md5=checksum,
                                is_deleted=False,
                                beatmap_status=BeatmapRankStatus(ranked),
                            )
                        )

                sync_record = BeatmapSync(
                    beatmapset_id=beatmapset_id,
                    beatmaps=beatmaps,
                    beatmap_status=status,
                )
                session.add(sync_record)
                await session.commit()
                await session.refresh(sync_record)
            else:
                ranked = beatmapset.get("ranked")
                if ranked is None:
                    raise ValueError("ranked field is required")
                beatmap_list = beatmapset.get("beatmaps", [])
                beatmaps = []
                for bm in beatmap_list:
                    bm_id = bm.get("id")
                    checksum = bm.get("checksum")
                    bm_ranked = bm.get("ranked")
                    if bm_id is None or checksum is None or bm_ranked is None:
                        continue
                    beatmaps.append(
                        SavedBeatmapMeta(
                            beatmap_id=bm_id,
                            md5=checksum,
                            is_deleted=False,
                            beatmap_status=BeatmapRankStatus(bm_ranked),
                        )
                    )
                sync_record.beatmaps = beatmaps
                sync_record.beatmap_status = BeatmapRankStatus(ranked)
            if calculate_next_sync:
                processing = ProcessingBeatmapset(beatmapset, sync_record)
                next_time_delta = processing.calculate_next_sync_time()
                if not next_time_delta:
                    # for qualified -> ranked, run immediate sync
                    await BeatmapsetUpdateService._sync_immediately(self, beatmapset)
                    return
                sync_record.next_sync_time = utcnow() + next_time_delta
            beatmapset_id = beatmapset.get("id")
            if beatmapset_id:
                logger.opt(colors=True).debug(f"<g>[{beatmapset_id}]</g> next sync at {sync_record.next_sync_time}")
            await session.commit()

    async def _sync_immediately(self, beatmapset: EnsuredBeatmapset) -> None:
        async with with_db() as session:
            record = await session.get(BeatmapSync, beatmapset["id"])
            if not record:
                record = BeatmapSync(
                    beatmapset_id=beatmapset["id"],
                    beatmaps=[],
                    beatmap_status=BeatmapRankStatus(beatmapset["ranked"]),
                )
                session.add(record)
                await session.commit()
                await session.refresh(record)
            await self.sync(record, session, beatmapset=beatmapset)
            await session.commit()

    async def sync(
        self,
        record: BeatmapSync,
        session: AsyncSession,
        *,
        beatmapset: EnsuredBeatmapset | None = None,
    ):
        logger.opt(colors=True).debug(f"<g>[{record.beatmapset_id}]</g> syncing...")
        if beatmapset is None:
            try:
                beatmapset = cast(EnsuredBeatmapset, await self.fetcher.get_beatmapset(record.beatmapset_id))
            except Exception as e:
                if isinstance(e, HTTPStatusError) and e.response.status_code == 404:
                    logger.opt(colors=True).warning(
                        f"<g>[{record.beatmapset_id}]</g> beatmapset not found (404), removing from sync list"
                    )
                    await session.delete(record)
                    return
                if isinstance(e, HTTPError):
                    logger.opt(colors=True).warning(
                        f"<g>[{record.beatmapset_id}]</g> "
                        f"failed to fetch beatmapset: [{e.__class__.__name__}] {e}, retrying later"
                    )
                else:
                    logger.opt(colors=True).exception(
                        f"<g>[{record.beatmapset_id}]</g> unexpected error: {e}, retrying later"
                    )
                record.next_sync_time = utcnow() + timedelta(seconds=MIN_DELTA)
                return
        processing = ProcessingBeatmapset(beatmapset, record)
        changed_beatmaps = processing.changed_beatmaps
        changed = processing.beatmapset_changed or changed_beatmaps
        if changed:
            record.beatmaps = [
                SavedBeatmapMeta(
                    beatmap_id=bm["id"],
                    md5=bm["checksum"],
                    is_deleted=False,
                    beatmap_status=BeatmapRankStatus(bm["ranked"]),
                )
                for bm in beatmapset["beatmaps"]
            ]
            record.beatmap_status = BeatmapRankStatus(beatmapset["ranked"])
            record.consecutive_no_change = 0

            bg_tasks.add_task(
                self._process_changed_beatmaps,
                changed_beatmaps,
                beatmapset["beatmaps"],
            )
            bg_tasks.add_task(
                self._process_changed_beatmapset,
                beatmapset,
            )
        else:
            record.consecutive_no_change += 1

        next_time_delta = processing.calculate_next_sync_time()
        if not next_time_delta:
            logger.opt(colors=True).info(
                f"<yellow>[{beatmapset['id']}]</yellow> beatmapset has transformed to ranked or loved,"
                f" removing from sync list"
            )
            await session.delete(record)
        else:
            record.next_sync_time = utcnow() + next_time_delta
            logger.opt(colors=True).debug(f"<g>[{record.beatmapset_id}]</g> next sync at {record.next_sync_time}")

    async def _update_beatmaps(self):
        async with with_db() as session:
            logger.info("checking for beatmapset updates...")
            now = utcnow()
            records = await session.exec(
                select(BeatmapSync)
                .where(BeatmapSync.next_sync_time <= now)
                .order_by(col(BeatmapSync.next_sync_time).desc())
            )
            for record in records:
                await self.sync(record, session)
            await session.commit()

    async def _process_changed_beatmapset(self, beatmapset: EnsuredBeatmapset):
        async with with_db() as session:
            db_beatmapset = await session.get(Beatmapset, beatmapset["id"])
            new_beatmapset = await Beatmapset.from_resp_no_save(beatmapset)  # pyright: ignore[reportArgumentType]
            if db_beatmapset:
                await session.merge(new_beatmapset)
            await get_beatmapset_cache_service(get_redis()).invalidate_beatmapset_cache(beatmapset["id"])
            await session.commit()

    async def _process_changed_beatmaps(self, changed: list[ChangedBeatmap], beatmaps_list: list[EnsuredBeatmap]):
        storage_service = get_storage_service()
        beatmaps = {bm["id"]: bm for bm in beatmaps_list}

        async with with_db() as session:

            async def _remove_old_scores(beatmap: Beatmap, old_checksum: str | None, was_ranked: bool) -> list[str]:
                replay_filenames: list[str] = []
                query = select(Score).where(Score.beatmap_id == beatmap.id)
                if beatmap.deleted_at is None:
                    query = query.where(Score.map_md5 != beatmap.checksum)
                scores = (await session.exec(query)).all()
                # Reverse the previous revision once per player and mode, including maps with no public board.
                if was_ranked:
                    bests: dict[tuple[int, GameMode], Score] = {}
                    for score in scores:
                        if not score.processed or not score.passed or score.map_md5 != old_checksum:
                            continue
                        key = (score.user_id, score.gamemode)
                        if score.score_version is None and score.beats(bests.get(key)):
                            bests[key] = score
                    for key, best in bests.items():
                        statistics = await session.get(UserStatistics, key)
                        if statistics:
                            statistics.replace_ranked_best(best, None)
                            await statistics.update_maximum_combo(session, best.id)

                for score in scores:
                    if settings.old_score_processing_mode == OldScoreProcessingMode.STRICT:
                        replay_filenames.append(score.replay_filename)
                        await score.delete(session, storage_service, delete_replay=False)
                    elif settings.old_score_processing_mode == OldScoreProcessingMode.NORMAL:
                        if await score.awaitable_attrs.best_score:
                            assert score.best_score is not None
                            await session.delete(score.best_score)
                        if await score.awaitable_attrs.ranked_score:
                            assert score.ranked_score is not None
                            await score.ranked_score.delete(session)
                if scores:
                    logger.opt(colors=True).info(f"<g>[beatmap: {beatmap.id}]</g> processed {len(scores)} old scores")
                return replay_filenames

            for change in changed:
                beatmap = beatmaps.get(change.beatmap_id)
                if not beatmap:
                    logger.opt(colors=True).warning(
                        f"<g>[beatmap: {change.beatmap_id}]</g> beatmap data not found in beatmapset, skipping"
                    )
                    continue
                if change.type == BeatmapChangeType.MAP_ADDED:
                    logger.opt(colors=True).info(
                        f"<g>[{beatmap['beatmapset_id']}]</g> adding beatmap <blue>{beatmap['id']}</blue>"
                    )
                    await Beatmap.from_resp_no_save(session, beatmap)  # pyright: ignore[reportArgumentType]
                else:
                    logger.opt(colors=True).info(
                        f"<g>[{beatmap['beatmapset_id']}]</g> processing beatmap <blue>{beatmap['id']}</blue> "
                        f"change <cyan>{change.type}</cyan>"
                    )
                    existing_beatmap = await _lock_beatmap_for_score_cleanup(session, change.beatmap_id)
                    if existing_beatmap is None:
                        await session.rollback()
                        continue
                    old_checksum = existing_beatmap.checksum
                    was_ranked = existing_beatmap.deleted_at is None and (
                        existing_beatmap.beatmap_status.ranked() or settings.enable_all_beatmap_pp
                    )
                    had_leaderboard = existing_beatmap.deleted_at is None and (
                        existing_beatmap.beatmap_status.has_leaderboard() or settings.enable_all_beatmap_leaderboard
                    )
                    if change.type == BeatmapChangeType.MAP_DELETED:
                        existing_beatmap.deleted_at = utcnow()
                    else:
                        updated = await Beatmap.from_resp_no_save(session, beatmap)  # pyright: ignore[reportArgumentType]
                        await session.merge(updated)
                    replay_filenames = []
                    await session.flush()
                    if change.type == BeatmapChangeType.STATUS_CHANGED:
                        await _reconcile_status_change(
                            session, existing_beatmap, was_ranked=was_ranked, had_leaderboard=had_leaderboard
                        )
                    else:
                        replay_filenames = await _remove_old_scores(existing_beatmap, old_checksum, was_ranked)
                    await session.commit()
                    # A storage failure cannot roll back committed map/statistics changes.
                    for filename in replay_filenames:
                        try:
                            await storage_service.delete_file(filename)
                        except Exception:
                            logger.exception("Failed to delete obsolete replay {}; retry storage cleanup", filename)
                await get_beatmapset_cache_service(get_redis()).invalidate_beatmap_lookup_cache(change.beatmap_id)


service: BeatmapsetUpdateService | None = None


def init_beatmapset_update_service(fetcher: "Fetcher") -> BeatmapsetUpdateService:
    global service
    if service is None:
        service = BeatmapsetUpdateService(fetcher)
    if settings.enable_auto_beatmap_sync:
        bg_tasks.add_task(service.add_missing_beatmapsets)
    return service


def get_beatmapset_update_service() -> BeatmapsetUpdateService:
    assert service is not None, "BeatmapsetUpdateService is not initialized"
    return service
