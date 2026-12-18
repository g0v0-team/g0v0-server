"""Serialize same-user presence notices that arrive on concurrent background tasks."""

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

from app.helpers.time import as_utc
from app.log import log

logger = log("UserPresenceMailbox")

ApplyPresence = Callable[[int, bool | None, datetime | None], Awaitable[None]]
PresenceNotice = tuple[bool | None, datetime | None, ApplyPresence]

_PRESENCE_RETRY_INITIAL_DELAY = 0.5
_PRESENCE_RETRY_MAX_DELAY = 30.0

_presence_queues: dict[int, deque[PresenceNotice]] = {}
_presence_workers: dict[int, asyncio.Task[None]] = {}
_presence_worker_lock = asyncio.Lock()


def parse_presence_event_time(raw: object) -> datetime | None:
    """Parse an optional sender-provided presence timestamp.

    Returns None when the field is absent or invalid.

    The realtime service doesn't send ``event_time`` yet, so callers must not substitute
    receipt time for ordering in case for that the presence event is missing a timestamp.
    """
    if isinstance(raw, datetime):
        if raw.tzinfo is None:
            return raw.replace(tzinfo=UTC)
        return raw.astimezone(UTC)
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int | float):
        try:
            return datetime.fromtimestamp(float(raw), tz=UTC)
        except (OverflowError, OSError, ValueError):
            return None
    if isinstance(raw, str):
        try:
            parsed = datetime.fromisoformat(raw)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)
    return None


def is_stale_presence(existing_presence_time: datetime | None, event_time: datetime | None) -> bool:
    """Return whether a presence event is older than the last applied presence update."""
    if existing_presence_time is None or event_time is None:
        return False

    # Only use the presence timestamp for ordering.
    # This is to make sure that notices without a sender timestamp are applied in receive order.
    return as_utc(event_time) < as_utc(existing_presence_time)


def reset_presence_mailbox_for_tests() -> None:
    """Clear mailbox state between tests. Cancels any leftover workers."""
    for worker in _presence_workers.values():
        worker.cancel()
    _presence_workers.clear()
    _presence_queues.clear()


async def enqueue_user_presence(
    user_id: int,
    is_online: bool | None,
    event_time: datetime | None,
    apply: ApplyPresence,
) -> None:
    """Queue a presence notice so same-user updates are applied in receive order."""
    async with _presence_worker_lock:
        queue = _presence_queues.get(user_id)
        if queue is None:
            queue = deque()
            _presence_queues[user_id] = queue
        queue.append((is_online, event_time, apply))
        worker = _presence_workers.get(user_id)
        if worker is None or worker.done():
            _presence_workers[user_id] = asyncio.create_task(_run_presence_worker(user_id))


async def _run_presence_worker(user_id: int) -> None:
    retry_delay = _PRESENCE_RETRY_INITIAL_DELAY
    pending: PresenceNotice | None = None
    try:
        while True:
            if pending is None:
                async with _presence_worker_lock:
                    queue = _presence_queues.get(user_id)
                    if queue is None or not queue:
                        _presence_workers.pop(user_id, None)
                        _presence_queues.pop(user_id, None)
                        return
                    pending = queue.popleft()
            is_online, event_time, apply = pending
            try:
                await apply(user_id, is_online, event_time)
            except Exception as e:
                # Keep the failed notice at the head of this user's queue and
                # retry with backoff so newer notices cannot overtake it.
                logger.exception(
                    f"Error applying presence update for user ID {user_id}: {e}; retrying in {retry_delay:.1f}s"
                )
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, _PRESENCE_RETRY_MAX_DELAY)
                continue
            pending = None
            retry_delay = _PRESENCE_RETRY_INITIAL_DELAY
    except Exception as e:
        logger.exception(f"Presence worker failed for user ID {user_id}: {e}")
        async with _presence_worker_lock:
            _presence_workers.pop(user_id, None)
            queue = _presence_queues.get(user_id)
            if pending is not None:
                if queue is None:
                    queue = deque()
                    _presence_queues[user_id] = queue
                queue.appendleft(pending)
            if queue:
                _presence_workers[user_id] = asyncio.create_task(_run_presence_worker(user_id))
