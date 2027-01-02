#!/usr/bin/env python3
"""Schedule maintenance windows, idle-triggered updates and lazer shutdown notices.

The lazer client shows ``ServerShutdownNotification`` when a multiplayer room
contains a ``ServerShuttingDownCountdown``. Only the realtime server can push
that room state, so this tool publishes a ``server_maintenance`` IPC notice to
``g0v0:ipc:realtime`` and keeps the schedule in Redis for ``status``/``cancel``.

``idle-update`` additionally polls the app and realtime health endpoints until
no players, rooms or websocket connections have been seen for a grace period,
then runs the deployment under a Redis lock. When ``--max-wait`` expires it can
fall back to a visible shutdown countdown before updating.

Examples:
    uv run python tools/maintenance.py schedule --in 10m --action update
    uv run python tools/maintenance.py schedule --at 03:00 --action stop --services app,realtime --detach
    uv run python tools/maintenance.py idle-update --idle-for 10m --detach
    uv run python tools/maintenance.py idle-update --action update \
        --prepare-command "./update.sh --prepare" --command "./update.sh --apply"
    uv run python tools/maintenance.py status
    uv run python tools/maintenance.py cancel
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import (
    datetime,
    time as dt_time,
    timedelta,
)
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from typing import Any
from uuid import uuid4

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from app.config import settings

import httpx
from redis.asyncio import Redis

IPC_CHANNEL = "g0v0:ipc:realtime"
IPC_SOURCE_SERVER = "lazer"
NOTICE_NAME = "server_maintenance"
STATE_KEY = "g0v0:maintenance"
HEARTBEAT_KEY = "g0v0:maintenance:heartbeat"
EXEC_LOCK_KEY = "g0v0:maintenance:lock"
STATE_TTL_BUFFER_SECONDS = 3600
DEFAULT_SERVICES = ("app", "realtime")
ACTIONS = ("notify", "restart", "update", "stop", "custom")
IDLE_ACTIONS = ("restart", "update", "stop", "custom")
REALTIME_COUNTER_KEYS = ("players_online", "multiplayer_rooms", "websocket_connections")
STABLE_IDLE_COUNTER_KEYS = ("players_online", "active_sessions", "multiplayer_rooms")
# pending_scores is reported for monitoring but must not gate maintenance: failed scores
# stay queued for retry indefinitely (see ScoreProcessingQueue) and would block idle forever.
STABLE_COUNTER_KEYS = (*STABLE_IDLE_COUNTER_KEYS, "pending_scores")
# Both the backend and its nginx front-end are recreated so nginx re-resolves the
# upstream container IP after the backend container is replaced.
STABLE_COMPOSE_SERVICES = ("stable", "nginx")

DEFAULT_HEALTH_TIMEOUT_SECONDS = 5.0
DEFAULT_VERIFY_TIMEOUT_SECONDS = 120.0
VERIFY_POLL_SECONDS = 3.0
IDLE_REPORT_INTERVAL_SECONDS = 60.0
IDLE_WAIT_SLICE_SECONDS = 1.0
HEARTBEAT_TTL_SECONDS = 30
HEARTBEAT_INTERVAL_SECONDS = 5
EXEC_LOCK_TTL_SECONDS = 120
EXEC_LOCK_REFRESH_SECONDS = 20
EXEC_LOCK_WAIT_SECONDS = 60.0

_DURATION_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400}
_DURATION_PART_RE = re.compile(r"\s*(\d+)\s*([smhd])\s*", re.IGNORECASE)
_TIME_ONLY_RE = re.compile(r"\d{1,2}:\d{2}(?::\d{2})?")
_QUIET_HOURS_RE = re.compile(r"(\d{1,2}):(\d{2})\s*[-~]\s*(\d{1,2}):(\d{2})")
_ROOT_DIR = Path(__file__).resolve().parent.parent
_DETACHED_LOG = _ROOT_DIR / "logs" / "maintenance.log"

_LUA_DELETE_STATE_IF_OWNED = """
local raw = redis.call('GET', KEYS[1])
if not raw then
    return 0
end
local ok, state = pcall(cjson.decode, raw)
if not ok or type(state) ~= 'table' or state.id ~= ARGV[1] then
    return 0
end
return redis.call('DEL', KEYS[1])
"""

_LUA_SET_STATE_IF_OWNED = """
local raw = redis.call('GET', KEYS[1])
if not raw then
    return 0
end
local ok, state = pcall(cjson.decode, raw)
if not ok or type(state) ~= 'table' or state.id ~= ARGV[1] then
    return 0
end
if ARGV[3] == '1' then
    redis.call('SET', KEYS[1], ARGV[2], 'EX', tonumber(ARGV[4]))
else
    redis.call('SET', KEYS[1], ARGV[2])
end
return 1
"""

_LUA_DELETE_KEY_IF_VALUE = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""

_LUA_REFRESH_KEY_IF_VALUE = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
    return 0
end
return redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
"""

Command = list[str] | str


def parse_duration(value: str) -> int:
    """Parse a duration such as ``30s``, ``10m`` or ``1h30m`` into seconds."""
    text = value.strip()
    if text.isdigit():
        seconds = int(text)
        if seconds <= 0:
            raise ValueError("duration must be greater than zero")
        return seconds

    total = 0
    position = 0
    while position < len(text):
        match = _DURATION_PART_RE.match(text, position)
        if match is None:
            raise ValueError(f"invalid duration {value!r}; use forms like 30s, 10m, 1h30m, 1d")
        total += int(match.group(1)) * _DURATION_UNITS[match.group(2).lower()]
        position = match.end()

    if total <= 0:
        raise ValueError("duration must be greater than zero")
    return total


def parse_optional_duration(value: str) -> int:
    """Parse a duration that may be disabled with ``0``/``none``/``off``."""
    if value.strip().lower() in {"0", "none", "off"}:
        return 0
    return parse_duration(value)


def parse_target_time(value: str, now: datetime) -> datetime:
    """Parse an absolute local time (``HH:MM`` or ISO 8601) into an aware datetime."""
    text = value.strip()
    if _TIME_ONLY_RE.fullmatch(text):
        parsed_time = datetime.strptime(text, "%H:%M:%S" if text.count(":") == 2 else "%H:%M").time()
        target = datetime.combine(now.date(), parsed_time, tzinfo=now.tzinfo)
        if target <= now:
            target += timedelta(days=1)
        return target

    try:
        target = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"invalid time {value!r}; use HH:MM or an ISO 8601 datetime") from exc

    if target.tzinfo is None:
        target = target.replace(tzinfo=now.tzinfo)
    if target <= now:
        raise ValueError(f"target time {target.isoformat()} is in the past")
    return target


def parse_quiet_hours(value: str | None) -> tuple[dt_time, dt_time] | None:
    """Parse ``HH:MM-HH:MM`` into a start/end pair, allowing windows across midnight."""
    if not value:
        return None
    match = _QUIET_HOURS_RE.fullmatch(value.strip())
    if match is None:
        raise ValueError(f"invalid quiet hours {value!r}; use HH:MM-HH:MM such as 02:00-06:00")
    start_hour, start_minute, end_hour, end_minute = (int(group) for group in match.groups())
    if not (0 <= start_hour <= 23 and 0 <= end_hour <= 23 and 0 <= start_minute <= 59 and 0 <= end_minute <= 59):
        raise ValueError(f"invalid quiet hours {value!r}; hour/minute out of range")
    start = dt_time(start_hour, start_minute)
    end = dt_time(end_hour, end_minute)
    if start == end:
        raise ValueError("quiet hours start and end must differ")
    return start, end


def normalize_quiet_hours(quiet_hours: tuple[dt_time, dt_time] | None) -> str | None:
    if quiet_hours is None:
        return None
    start, end = quiet_hours
    return f"{start.strftime('%H:%M')}-{end.strftime('%H:%M')}"


def in_quiet_hours(now: datetime, quiet_hours: tuple[dt_time, dt_time] | None) -> bool:
    """Return whether ``now`` falls inside the quiet window, wrapping over midnight if needed."""
    if quiet_hours is None:
        return True
    start, end = quiet_hours
    current = now.time()
    if start < end:
        return start <= current < end
    return current >= start or current < end


def parse_services(value: str) -> list[str]:
    services = [service.strip() for service in value.split(",") if service.strip()]
    if not services:
        raise ValueError("--services must contain at least one compose service")
    return services


def format_duration(seconds: float) -> str:
    total = max(0, round(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    parts: list[str] = []
    if hours:
        parts.append(f"{hours}h")
    if minutes:
        parts.append(f"{minutes}m")
    if secs or not parts:
        parts.append(f"{secs}s")
    return " ".join(parts)


def build_ipc_message(data: dict[str, Any]) -> str:
    return json.dumps(
        {
            "type": "notice",
            "name": NOTICE_NAME,
            "uuid": str(uuid4()),
            "source_server": IPC_SOURCE_SERVER,
            "data": data,
        }
    )


async def publish_maintenance_notice(
    redis: Redis,
    *,
    delay_seconds: int,
    cancel: bool,
    disconnect_clients: bool,
) -> int:
    payload = build_ipc_message(
        {
            "delay_seconds": delay_seconds,
            "cancel": cancel,
            "disconnect_clients": disconnect_clients,
        }
    )
    return int(await redis.publish(IPC_CHANNEL, payload))


def resolve_redis_url(args: argparse.Namespace) -> str:
    return args.redis_url or os.environ.get("MAINTENANCE_REDIS_URL") or settings.redis_url


def resolve_health_urls(args: argparse.Namespace) -> tuple[str, str, str | None]:
    base = (
        getattr(args, "health_base_url", None)
        or os.environ.get("MAINTENANCE_HEALTH_BASE_URL")
        or str(settings.server_url)
    )
    base = base.rstrip("/")
    app_url = getattr(args, "app_health_url", None) or os.environ.get("MAINTENANCE_APP_HEALTH_URL") or f"{base}/health"
    realtime_url = (
        getattr(args, "realtime_health_url", None)
        or os.environ.get("MAINTENANCE_REALTIME_HEALTH_URL")
        or f"{base}/realtime-health"
    )
    stable_url = getattr(args, "stable_health_url", None) or os.environ.get("MAINTENANCE_STABLE_HEALTH_URL")
    return str(app_url), str(realtime_url), str(stable_url) if stable_url else None


def load_state(raw: str | bytes | None) -> dict[str, Any] | None:
    if not raw:
        return None
    if isinstance(raw, bytes):
        try:
            raw = raw.decode()
        except UnicodeDecodeError:
            return None
    try:
        state = json.loads(raw)
    except json.JSONDecodeError:
        return None
    return state if isinstance(state, dict) else None


def compose_command(compose_file: str | None) -> list[str]:
    compose = ["docker", "compose"]
    if compose_file:
        compose.extend(["-f", str(compose_file)])
    return compose


def build_command_stages(state: dict[str, Any]) -> list[Command]:
    """Return the commands to run in order for the scheduled action."""
    action = state.get("action")
    if action == "notify":
        return []
    if command := state.get("command"):
        return [str(command)]

    services = [str(service) for service in state.get("services", [])]
    compose = compose_command(state.get("compose_file"))
    if action in ("restart", "stop"):
        return [[*compose, str(action), *services]]
    if action == "update":
        subcommand = "build" if state.get("build") else "pull"
        return [[*compose, subcommand, *services], [*compose, "up", "-d", *services]]
    raise ValueError(f"unsupported maintenance action: {action!r}")


def split_idle_stages(state: dict[str, Any]) -> tuple[list[Command], Command | None]:
    """Split the idle-mode plan into safe-to-prepare commands and the final apply command."""
    prepare: list[Command] = []
    if prepare_command := state.get("prepare_command"):
        prepare.append(str(prepare_command))
    stages = build_command_stages(state)
    if not stages:
        return prepare, None
    if state.get("action") == "update" and not state.get("command") and len(stages) > 1:
        return [*prepare, *stages[:-1]], stages[-1]
    return prepare, stages[-1]


def format_command(command: Command) -> str:
    if isinstance(command, str):
        return command
    return _shell_join(command)


def build_action_command(state: dict[str, Any]) -> Command | None:
    stages = build_command_stages(state)
    if not stages:
        return None
    if len(stages) == 1:
        return stages[0]
    return " && ".join(format_command(stage) for stage in stages)


def _shell_join(parts: list[str]) -> str:
    return " ".join(f'"{part}"' if " " in part else part for part in parts)


async def run_command(command: Command) -> int:
    print(f"[maintenance] running: {format_command(command)}", flush=True)

    def _run() -> int:
        if isinstance(command, str):
            completed = subprocess.run(command, shell=True, check=False)  # noqa: S602
        else:
            completed = subprocess.run(command, shell=False, check=False)  # noqa: S603
        return completed.returncode

    return await asyncio.to_thread(_run)


async def run_capture(command: list[str]) -> tuple[int, str, str]:
    def _run() -> tuple[int, str, str]:
        try:
            completed = subprocess.run(command, capture_output=True, text=True, check=False)  # noqa: S603
        except OSError as exc:
            return 127, "", str(exc)
        return completed.returncode, completed.stdout, completed.stderr

    return await asyncio.to_thread(_run)


async def delete_state_if_owned(redis: Redis, schedule_id: str) -> bool:
    result = await redis.eval(_LUA_DELETE_STATE_IF_OWNED, 1, STATE_KEY, schedule_id)
    return bool(result)


async def set_state_if_owned(
    redis: Redis,
    schedule_id: str,
    state: dict[str, Any],
    *,
    ttl_seconds: int | None,
) -> bool:
    ttl_flag = "1" if ttl_seconds else "0"
    result = await redis.eval(
        _LUA_SET_STATE_IF_OWNED,
        1,
        STATE_KEY,
        schedule_id,
        json.dumps(state),
        ttl_flag,
        str(ttl_seconds or 0),
    )
    return bool(result)


async def delete_key_if_value(redis: Redis, key: str, value: str) -> bool:
    result = await redis.eval(_LUA_DELETE_KEY_IF_VALUE, 1, key, value)
    return bool(result)


async def refresh_key_if_value(redis: Redis, key: str, value: str, ttl_seconds: int) -> bool:
    result = await redis.eval(_LUA_REFRESH_KEY_IF_VALUE, 1, key, value, str(ttl_seconds))
    return bool(result)


async def is_worker_alive(redis: Redis, schedule_id: str) -> bool:
    value = await redis.get(HEARTBEAT_KEY)
    if isinstance(value, bytes):
        value = value.decode()
    return value == schedule_id


class ProbeError(Exception):
    """Raised when a health endpoint cannot be read or returns an unexpected payload."""


@dataclass(frozen=True)
class HealthSnapshot:
    realtime: dict[str, int] | None
    realtime_error: str | None
    app_ok: bool
    app_error: str | None
    stable: dict[str, int] | None = None
    stable_error: str | None = None

    @property
    def healthy(self) -> bool:
        return self.realtime is not None and self.app_ok and self.stable_error is None

    @property
    def idle(self) -> bool:
        if not self.healthy or self.realtime is None:
            return False
        if not all(value == 0 for value in self.realtime.values()):
            return False
        return self.stable is None or all(self.stable.get(key, 0) == 0 for key in STABLE_IDLE_COUNTER_KEYS)

    @property
    def reason(self) -> str:
        if self.realtime_error is not None:
            return f"realtime health unavailable ({self.realtime_error})"
        if self.app_error is not None:
            return f"app health unavailable ({self.app_error})"
        if self.stable_error is not None:
            return f"stable health unavailable ({self.stable_error})"
        busy_parts: list[str] = []
        if self.realtime is not None:
            busy_parts.extend(f"{key}={value}" for key, value in self.realtime.items() if value)
        if self.stable is not None:
            busy_parts.extend(
                f"stable_{key}={self.stable.get(key, 0)}" for key in STABLE_IDLE_COUNTER_KEYS if self.stable.get(key, 0)
            )
        if busy_parts:
            return f"busy ({', '.join(busy_parts)})"
        return "idle"


async def fetch_json(url: str, timeout_seconds: float) -> dict[str, Any]:
    try:
        async with httpx.AsyncClient(timeout=timeout_seconds) as client:
            response = await client.get(url)
    except httpx.HTTPError as exc:
        raise ProbeError(type(exc).__name__) from exc
    if response.status_code != 200:
        raise ProbeError(f"HTTP {response.status_code}")
    try:
        payload = response.json()
    except ValueError as exc:
        raise ProbeError("response is not valid JSON") from exc
    if not isinstance(payload, dict):
        raise ProbeError("response is not a JSON object")
    return payload


def _parse_counters(payload: dict[str, Any], keys: tuple[str, ...], label: str) -> dict[str, int]:
    counters: dict[str, int] = {}
    for key in keys:
        value = payload.get(key)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ProbeError(f"unexpected {label} health payload (missing or invalid {key})")
        counters[key] = value
    return counters


def parse_realtime_counters(payload: dict[str, Any]) -> dict[str, int]:
    return _parse_counters(payload, REALTIME_COUNTER_KEYS, "realtime")


def parse_stable_counters(payload: dict[str, Any]) -> dict[str, int]:
    return _parse_counters(payload, STABLE_COUNTER_KEYS, "stable")


async def _probe_realtime(url: str, timeout_seconds: float) -> tuple[dict[str, int] | None, str | None]:
    try:
        return parse_realtime_counters(await fetch_json(url, timeout_seconds)), None
    except ProbeError as exc:
        return None, str(exc)


async def _probe_app(url: str, timeout_seconds: float) -> tuple[bool, str | None]:
    try:
        await fetch_json(url, timeout_seconds)
    except ProbeError as exc:
        return False, str(exc)
    return True, None


async def _probe_stable(url: str | None, timeout_seconds: float) -> tuple[dict[str, int] | None, str | None]:
    if not url:
        return None, None
    try:
        return parse_stable_counters(await fetch_json(url, timeout_seconds)), None
    except ProbeError as exc:
        return None, str(exc)


async def probe_health(
    app_health_url: str,
    realtime_health_url: str,
    timeout_seconds: float,
    stable_health_url: str | None = None,
) -> HealthSnapshot:
    (realtime, realtime_error), (app_ok, app_error), (stable, stable_error) = await asyncio.gather(
        _probe_realtime(realtime_health_url, timeout_seconds),
        _probe_app(app_health_url, timeout_seconds),
        _probe_stable(stable_health_url, timeout_seconds),
    )
    return HealthSnapshot(realtime, realtime_error, app_ok, app_error, stable, stable_error)


async def wait_for_healthy(
    app_health_url: str,
    realtime_health_url: str,
    timeout_seconds: float,
    stable_health_url: str | None = None,
) -> tuple[bool, HealthSnapshot]:
    deadline = time.monotonic() + timeout_seconds
    probe_timeout = min(DEFAULT_HEALTH_TIMEOUT_SECONDS, max(1.0, timeout_seconds))
    while True:
        snapshot = await probe_health(app_health_url, realtime_health_url, probe_timeout, stable_health_url)
        if snapshot.healthy:
            return True, snapshot
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False, snapshot
        await asyncio.sleep(min(VERIFY_POLL_SECONDS, remaining))


async def _heartbeat_loop(redis: Redis, schedule_id: str) -> None:
    while True:
        try:
            await redis.set(HEARTBEAT_KEY, schedule_id, ex=HEARTBEAT_TTL_SECONDS)
        except Exception as exc:
            print(f"[maintenance] warning: failed to refresh worker heartbeat: {exc}", file=sys.stderr, flush=True)
        await asyncio.sleep(HEARTBEAT_INTERVAL_SECONDS)


@asynccontextmanager
async def worker_heartbeat(redis: Redis, schedule_id: str) -> AsyncIterator[None]:
    task = asyncio.create_task(_heartbeat_loop(redis, schedule_id))
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


class ExecutionLockBusyError(RuntimeError):
    """Raised when another maintenance action still holds the execution lock."""


async def _refresh_lock_loop(redis: Redis, owner: str) -> None:
    while True:
        try:
            await refresh_key_if_value(redis, EXEC_LOCK_KEY, owner, EXEC_LOCK_TTL_SECONDS)
        except Exception as exc:
            print(f"[maintenance] warning: failed to refresh execution lock: {exc}", file=sys.stderr, flush=True)
        await asyncio.sleep(EXEC_LOCK_REFRESH_SECONDS)


@asynccontextmanager
async def execution_lock(
    redis: Redis,
    owner: str,
    wait_seconds: float = EXEC_LOCK_WAIT_SECONDS,
) -> AsyncIterator[None]:
    deadline = time.monotonic() + wait_seconds
    while not await redis.set(EXEC_LOCK_KEY, owner, nx=True, ex=EXEC_LOCK_TTL_SECONDS):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ExecutionLockBusyError(EXEC_LOCK_KEY)
        await asyncio.sleep(min(1.0, remaining))

    refresh = asyncio.create_task(_refresh_lock_loop(redis, owner))
    try:
        yield
    finally:
        refresh.cancel()
        with suppress(asyncio.CancelledError):
            await refresh
        await delete_key_if_value(redis, EXEC_LOCK_KEY, owner)


@dataclass(frozen=True)
class ServiceImage:
    compose_file: str | None
    service: str
    image_name: str
    image_id: str


def compose_targets(state: dict[str, Any]) -> list[tuple[str | None, str]]:
    compose_file = str(state["compose_file"]) if state.get("compose_file") else None
    targets: list[tuple[str | None, str]] = [(compose_file, str(service)) for service in state.get("services", [])]
    if stable_compose_file := state.get("stable_compose_file"):
        targets.extend((str(stable_compose_file), service) for service in STABLE_COMPOSE_SERVICES)
    return targets


async def snapshot_service_images(state: dict[str, Any]) -> list[ServiceImage]:
    targets = compose_targets(state)
    if not targets:
        return []
    images: list[ServiceImage] = []
    for compose_file, service in targets:
        compose = compose_command(compose_file)
        returncode, stdout, _ = await run_capture([*compose, "ps", "-q", service])
        lines = stdout.strip().splitlines()
        container_id = lines[0].strip() if returncode == 0 and lines else ""
        if not container_id:
            print(
                f"[maintenance] warning: cannot find a running container for service {service!r}; "
                "rollback will be unavailable for it",
                file=sys.stderr,
                flush=True,
            )
            continue
        returncode, stdout, _ = await run_capture(
            ["docker", "inspect", "--format", "{{.Config.Image}}|{{.Image}}", container_id]
        )
        output = stdout.strip()
        if returncode != 0 or "|" not in output:
            print(
                f"[maintenance] warning: failed to inspect the current image of service {service!r}",
                file=sys.stderr,
                flush=True,
            )
            continue
        image_name, image_id = output.split("|", 1)
        images.append(
            ServiceImage(
                compose_file=compose_file,
                service=service,
                image_name=image_name,
                image_id=image_id,
            )
        )
    return images


async def rollback_service_images(images: list[ServiceImage]) -> bool:
    if not images:
        print("[maintenance] no captured images are available for rollback", file=sys.stderr, flush=True)
        return False
    succeeded = True
    for image in images:
        returncode = await run_command(["docker", "image", "tag", image.image_id, image.image_name])
        if returncode != 0:
            print(
                f"[maintenance] failed to retag {image.image_name} to {image.image_id}",
                file=sys.stderr,
                flush=True,
            )
            succeeded = False
    groups: dict[str | None, list[ServiceImage]] = {}
    for image in images:
        groups.setdefault(image.compose_file, []).append(image)
    for compose_file, group in groups.items():
        services = [image.service for image in group]
        command = [*compose_command(compose_file), "up", "-d", "--force-recreate", "--no-build", *services]
        returncode = await run_command(command)
        if returncode != 0:
            print(f"[maintenance] rollback recreate exited with status {returncode}", file=sys.stderr, flush=True)
            succeeded = False
    return succeeded


async def is_schedule_active(redis: Redis, schedule_id: str) -> bool:
    state = load_state(await redis.get(STATE_KEY))
    return state is not None and state.get("id") == schedule_id


async def wait_until_due(redis: Redis, state: dict[str, Any], schedule_id: str) -> bool:
    target = datetime.fromisoformat(str(state["scheduled_at"]))
    last_report: datetime | None = None

    while True:
        now = datetime.now(target.tzinfo)
        remaining = (target - now).total_seconds()
        if remaining <= 0:
            return await is_schedule_active(redis, schedule_id)

        if not await is_schedule_active(redis, schedule_id):
            return False

        if remaining <= 10 or last_report is None or (now - last_report).total_seconds() >= 30:
            print(
                f"[maintenance] {format_duration(remaining)} remaining until {target.isoformat()}",
                flush=True,
            )
            last_report = now

        await asyncio.sleep(min(1.0, remaining))


async def _sleep_until(redis: Redis, schedule_id: str, wake_at: datetime) -> bool:
    while True:
        remaining = (wake_at - datetime.now().astimezone()).total_seconds()
        if remaining <= 0:
            return await is_schedule_active(redis, schedule_id)
        await asyncio.sleep(min(remaining, IDLE_WAIT_SLICE_SECONDS))
        if not await is_schedule_active(redis, schedule_id):
            return False


def _idle_wait_reason(snapshot: HealthSnapshot, quiet_ok: bool, state: dict[str, Any]) -> str:
    if not quiet_ok and state.get("quiet_hours"):
        return f"outside quiet hours ({state['quiet_hours']}); {snapshot.reason}"
    return snapshot.reason


async def _run_prepare_commands(commands: list[Command]) -> int:
    for command in commands:
        returncode = await run_command(command)
        if returncode != 0:
            print(f"[maintenance] prepare command exited with status {returncode}", file=sys.stderr, flush=True)
            return returncode
    return 0


async def _apply_idle_action(
    redis: Redis,
    state: dict[str, Any],
    schedule_id: str,
    apply_command: Command,
    verify_timeout_seconds: float,
) -> int:
    app_health_url = str(state["app_health_url"])
    realtime_health_url = str(state["realtime_health_url"])
    stable_health_url = str(state["stable_health_url"]) if state.get("stable_health_url") else None
    action = state.get("action")
    rollback_enabled = bool(state.get("rollback")) and action == "update"
    images: list[ServiceImage] = []
    if rollback_enabled:
        images = await snapshot_service_images(state)

    print(f"[maintenance] executing {action}", flush=True)
    returncode = await run_command(apply_command)
    if returncode != 0:
        print(
            f"[maintenance] maintenance command exited with status {returncode}",
            file=sys.stderr,
            flush=True,
        )
        await delete_state_if_owned(redis, schedule_id)
        return returncode

    result = 0
    if action in ("restart", "update") and verify_timeout_seconds > 0:
        healthy, snapshot = await wait_for_healthy(
            app_health_url,
            realtime_health_url,
            verify_timeout_seconds,
            stable_health_url,
        )
        if healthy:
            print("[maintenance] health verification passed", flush=True)
        else:
            print(f"[maintenance] health verification failed: {snapshot.reason}", file=sys.stderr, flush=True)
            result = 1
            if rollback_enabled:
                if images:
                    print("[maintenance] rolling back to the previous images", file=sys.stderr, flush=True)
                    if await rollback_service_images(images):
                        print("[maintenance] rollback finished; previous images restored", file=sys.stderr, flush=True)
                    else:
                        print(
                            "[maintenance] rollback failed; manual intervention required",
                            file=sys.stderr,
                            flush=True,
                        )
                else:
                    print("[maintenance] no previous images captured; cannot roll back", file=sys.stderr, flush=True)

    if result == 0:
        print("[maintenance] maintenance action completed", flush=True)
    await delete_state_if_owned(redis, schedule_id)
    return result


async def _attempt_idle_maintenance(
    redis: Redis,
    state: dict[str, Any],
    schedule_id: str,
    app_health_url: str,
    realtime_health_url: str,
    stable_health_url: str | None,
    health_timeout_seconds: float,
    verify_timeout_seconds: float,
    quiet_hours: tuple[dt_time, dt_time] | None,
) -> int | None:
    prepare_commands, apply_command = split_idle_stages(state)
    if apply_command is None:
        print("[maintenance] nothing to execute", flush=True)
        await delete_state_if_owned(redis, schedule_id)
        return 0

    try:
        async with execution_lock(redis, schedule_id):
            if not await is_schedule_active(redis, schedule_id):
                print("[maintenance] schedule cancelled; skipping maintenance action", flush=True)
                return 0

            snapshot = await probe_health(
                app_health_url,
                realtime_health_url,
                health_timeout_seconds,
                stable_health_url,
            )
            now = datetime.now().astimezone()
            quiet_ok = in_quiet_hours(now, quiet_hours)
            if not snapshot.idle or not quiet_ok:
                reason = _idle_wait_reason(snapshot, quiet_ok, state)
                print(
                    f"[maintenance] services are busy before maintenance ({reason}); returning to idle wait",
                    flush=True,
                )
                return None

            if prepare_commands:
                print("[maintenance] preparing deployment while services are idle", flush=True)
                returncode = await _run_prepare_commands(prepare_commands)
                if returncode != 0:
                    await delete_state_if_owned(redis, schedule_id)
                    return returncode
                snapshot = await probe_health(
                    app_health_url,
                    realtime_health_url,
                    health_timeout_seconds,
                    stable_health_url,
                )
                now = datetime.now().astimezone()
                quiet_ok = in_quiet_hours(now, quiet_hours)
                if not snapshot.idle or not quiet_ok:
                    print(
                        "[maintenance] services became busy during preparation "
                        f"({_idle_wait_reason(snapshot, quiet_ok, state)}); returning to idle wait",
                        flush=True,
                    )
                    return None

            return await _apply_idle_action(redis, state, schedule_id, apply_command, verify_timeout_seconds)
    except ExecutionLockBusyError:
        print("[maintenance] another maintenance action holds the execution lock; continuing to wait", flush=True)
        return None


async def _degrade_to_countdown(
    redis: Redis,
    state: dict[str, Any],
    schedule_id: str,
    countdown_seconds: int,
    verify_timeout_seconds: float,
) -> int | None:
    prepare_commands, apply_command = split_idle_stages(state)
    if apply_command is None:
        print("[maintenance] nothing to execute", flush=True)
        await delete_state_if_owned(redis, schedule_id)
        return 0

    try:
        async with execution_lock(redis, schedule_id):
            if not await is_schedule_active(redis, schedule_id):
                print("[maintenance] schedule cancelled; skipping maintenance action", flush=True)
                return 0

            if prepare_commands:
                print("[maintenance] max wait reached; preparing deployment before the shutdown countdown", flush=True)
                returncode = await _run_prepare_commands(prepare_commands)
                if returncode != 0:
                    await delete_state_if_owned(redis, schedule_id)
                    return returncode

            now = datetime.now().astimezone()
            scheduled_at = now + timedelta(seconds=countdown_seconds)
            countdown_state = {**state, "scheduled_at": scheduled_at.isoformat(), "degraded_at": now.isoformat()}
            ttl_seconds = countdown_seconds + STATE_TTL_BUFFER_SECONDS
            if not await set_state_if_owned(redis, schedule_id, countdown_state, ttl_seconds=ttl_seconds):
                print("[maintenance] schedule cancelled; skipping maintenance action", flush=True)
                return 0

            subscribers = await publish_maintenance_notice(
                redis,
                delay_seconds=countdown_seconds,
                cancel=False,
                disconnect_clients=bool(state.get("disconnect_clients")),
            )
            print(
                f"[maintenance] max wait reached while services stayed busy; showing a "
                f"{format_duration(countdown_seconds)} shutdown countdown and updating at "
                f"{scheduled_at.strftime('%Y-%m-%d %H:%M:%S %z')}",
                flush=True,
            )
            if subscribers == 0:
                print(
                    "[maintenance] warning: no realtime subscriber on g0v0:ipc:realtime; "
                    "clients will not display the countdown",
                    file=sys.stderr,
                    flush=True,
                )

            if not await wait_until_due(redis, countdown_state, schedule_id):
                print("[maintenance] schedule cancelled; skipping maintenance action", flush=True)
                return 0

            if countdown_state.get("disconnect_clients"):
                await asyncio.sleep(1.0)

            return await _apply_idle_action(redis, state, schedule_id, apply_command, verify_timeout_seconds)
    except ExecutionLockBusyError:
        print("[maintenance] another maintenance action holds the execution lock; continuing to wait", flush=True)
        return None


async def _run_scheduled_worker(redis: Redis, state: dict[str, Any], schedule_id: str) -> int:
    if not await wait_until_due(redis, state, schedule_id):
        print("[maintenance] schedule cancelled; skipping maintenance action", flush=True)
        return 0

    if state.get("disconnect_clients"):
        # Give realtime a moment to send ServerShuttingDown to the hubs
        # before the service is stopped or recreated.
        await asyncio.sleep(1.0)

    command = build_action_command(state)
    if command is None:
        print("[maintenance] countdown finished (notify-only action)", flush=True)
        await delete_state_if_owned(redis, schedule_id)
        return 0

    print(f"[maintenance] countdown finished; executing {state.get('action')}", flush=True)
    try:
        async with execution_lock(redis, schedule_id):
            if not await is_schedule_active(redis, schedule_id):
                print("[maintenance] schedule cancelled; skipping maintenance action", flush=True)
                return 0
            returncode = await run_command(command)
    except ExecutionLockBusyError:
        print("[maintenance] execution lock is held by another maintenance action", file=sys.stderr, flush=True)
        returncode = 1

    if returncode != 0:
        print(f"[maintenance] maintenance command exited with status {returncode}", file=sys.stderr, flush=True)
    await delete_state_if_owned(redis, schedule_id)
    return returncode


async def _run_idle_worker(redis: Redis, state: dict[str, Any], schedule_id: str) -> int:
    idle_seconds = int(state.get("idle_seconds", 300))
    poll_seconds = int(state.get("poll_interval_seconds", 30))
    countdown_seconds = int(state.get("countdown_seconds", 0))
    max_wait_seconds = int(state.get("max_wait_seconds", 0))
    verify_timeout_seconds = float(state.get("verify_timeout_seconds", 0))
    health_timeout_seconds = float(state.get("health_timeout_seconds", DEFAULT_HEALTH_TIMEOUT_SECONDS))
    app_health_url = str(state["app_health_url"])
    realtime_health_url = str(state["realtime_health_url"])
    stable_health_url = str(state["stable_health_url"]) if state.get("stable_health_url") else None
    quiet_hours = parse_quiet_hours(state.get("quiet_hours"))
    created_at = datetime.fromisoformat(str(state["created_at"]))
    deadline = created_at + timedelta(seconds=max_wait_seconds) if max_wait_seconds > 0 else None

    idle_since: datetime | None = None
    last_progress_report: datetime | None = None
    deadline_outside_quiet_reported = False

    while True:
        if not await is_schedule_active(redis, schedule_id):
            print("[maintenance] schedule cancelled; skipping maintenance action", flush=True)
            return 0

        now = datetime.now().astimezone()
        snapshot = await probe_health(
            app_health_url,
            realtime_health_url,
            health_timeout_seconds,
            stable_health_url,
        )
        quiet_ok = in_quiet_hours(now, quiet_hours)
        idle_now = snapshot.idle and quiet_ok

        if idle_now:
            if idle_since is None:
                idle_since = now
                print(
                    f"[maintenance] services are idle; waiting {format_duration(idle_seconds)} before maintenance",
                    flush=True,
                )
            if (now - idle_since).total_seconds() >= idle_seconds:
                outcome = await _attempt_idle_maintenance(
                    redis,
                    state,
                    schedule_id,
                    app_health_url,
                    realtime_health_url,
                    stable_health_url,
                    health_timeout_seconds,
                    verify_timeout_seconds,
                    quiet_hours,
                )
                if outcome is not None:
                    return outcome
                idle_since = None
                continue
        else:
            if idle_since is not None:
                print(
                    "[maintenance] services are no longer idle "
                    f"({_idle_wait_reason(snapshot, quiet_ok, state)}); resetting idle timer",
                    flush=True,
                )
            idle_since = None
            if (
                last_progress_report is None
                or (now - last_progress_report).total_seconds() >= IDLE_REPORT_INTERVAL_SECONDS
            ):
                print(
                    f"[maintenance] waiting for an idle window: {_idle_wait_reason(snapshot, quiet_ok, state)}",
                    flush=True,
                )
                last_progress_report = now

        if deadline is not None and now >= deadline and not idle_now:
            if not quiet_ok:
                if not deadline_outside_quiet_reported:
                    print(
                        "[maintenance] max wait reached outside quiet hours; waiting for the quiet window",
                        flush=True,
                    )
                    deadline_outside_quiet_reported = True
            elif countdown_seconds > 0:
                outcome = await _degrade_to_countdown(
                    redis,
                    state,
                    schedule_id,
                    countdown_seconds,
                    verify_timeout_seconds,
                )
                if outcome is not None:
                    return outcome
            else:
                print(
                    "[maintenance] max wait reached while services are still busy; aborting without updating",
                    file=sys.stderr,
                    flush=True,
                )
                await delete_state_if_owned(redis, schedule_id)
                return 1

        next_wake = now + timedelta(seconds=poll_seconds)
        if idle_since is not None:
            idle_target = idle_since + timedelta(seconds=idle_seconds)
            if idle_target < next_wake:
                next_wake = idle_target
        if not await _sleep_until(redis, schedule_id, next_wake):
            print("[maintenance] schedule cancelled; skipping maintenance action", flush=True)
            return 0


async def run_worker(redis_url: str, schedule_id: str) -> int:
    redis = Redis.from_url(redis_url, decode_responses=True)
    try:
        state = load_state(await redis.get(STATE_KEY))
        if state is None or state.get("id") != schedule_id:
            print("[maintenance] schedule is no longer active; nothing to do", flush=True)
            return 0
        async with worker_heartbeat(redis, schedule_id):
            if state.get("mode") == "idle":
                return await _run_idle_worker(redis, state, schedule_id)
            return await _run_scheduled_worker(redis, state, schedule_id)
    finally:
        with suppress(Exception):
            await delete_key_if_value(redis, HEARTBEAT_KEY, schedule_id)
        await redis.aclose()


async def cancel_schedule(redis_url: str, *, quiet: bool = False) -> int:
    redis = Redis.from_url(redis_url, decode_responses=True)
    try:
        subscribers = await publish_maintenance_notice(
            redis,
            delay_seconds=0,
            cancel=True,
            disconnect_clients=False,
        )
        deleted = await redis.delete(STATE_KEY)
        if not quiet:
            print(
                f"[maintenance] cancelled schedule (state_deleted={bool(deleted)}, realtime_subscribers={subscribers})",
                flush=True,
            )
        return 0
    finally:
        await redis.aclose()


async def schedule_command(args: argparse.Namespace) -> int:
    now = datetime.now().astimezone()
    if args.in_duration:
        delay_seconds = parse_duration(args.in_duration)
    elif args.at:
        target = parse_target_time(args.at, now)
        delay_seconds = max(1, math.ceil((target - now).total_seconds()))
    else:
        raise ValueError("one of --in or --at is required")
    target = now + timedelta(seconds=delay_seconds)

    redis_url = resolve_redis_url(args)
    services = parse_services(args.services)
    if args.action == "custom" and not args.command:
        raise ValueError("--action custom requires --command")
    if args.action == "notify" and args.command:
        raise ValueError("--command cannot be combined with --action notify")

    executes_action = args.action != "notify"
    disconnect_clients = args.disconnect
    if disconnect_clients is None:
        disconnect_clients = executes_action and "realtime" in services

    schedule_id = uuid4().hex
    state = {
        "id": schedule_id,
        "action": args.action,
        "services": services,
        "scheduled_at": target.isoformat(),
        "created_at": now.isoformat(),
        "disconnect_clients": disconnect_clients,
        "command": args.command,
        "compose_file": args.compose_file,
        "build": bool(args.build),
    }

    if args.dry_run:
        print(f"[maintenance] dry-run schedule {schedule_id}")
        print(f"  at: {target.isoformat()} (in {format_duration(delay_seconds)})")
        print(f"  action: {args.action} services={services} disconnect_clients={disconnect_clients}")
        payload = build_ipc_message(
            {"delay_seconds": delay_seconds, "cancel": False, "disconnect_clients": disconnect_clients}
        )
        print(f"  ipc channel: {IPC_CHANNEL}")
        print(f"  ipc payload: {payload}")
        print(f"  action command: {build_action_command(state)}")
        return 0

    redis = Redis.from_url(redis_url, decode_responses=True)
    try:
        existing = load_state(await redis.get(STATE_KEY))
        if existing is not None and existing.get("mode") == "idle":
            if await is_worker_alive(redis, str(existing.get("id"))):
                raise ValueError("an idle deployment is already active; run `cancel` first")
            print(
                "[maintenance] warning: replacing a stale idle deployment schedule",
                file=sys.stderr,
                flush=True,
            )
        await redis.set(STATE_KEY, json.dumps(state), ex=delay_seconds + STATE_TTL_BUFFER_SECONDS)
        subscribers = await publish_maintenance_notice(
            redis,
            delay_seconds=delay_seconds,
            cancel=False,
            disconnect_clients=disconnect_clients,
        )
    finally:
        await redis.aclose()

    print(f"[maintenance] scheduled {schedule_id}", flush=True)
    print(f"  at: {target.strftime('%Y-%m-%d %H:%M:%S %z')} (in {format_duration(delay_seconds)})", flush=True)
    print(f"  action: {args.action} services={services} disconnect_clients={disconnect_clients}", flush=True)
    if subscribers == 0:
        print(
            "[maintenance] warning: no realtime subscriber on g0v0:ipc:realtime; "
            "clients will not display the shutdown countdown until realtime is running",
            file=sys.stderr,
            flush=True,
        )

    if not executes_action:
        return 0

    if args.detach:
        return _detach_worker(schedule_id, redis_url)

    return await run_worker(redis_url, schedule_id)


async def idle_update_command(args: argparse.Namespace) -> int:
    now = datetime.now().astimezone()
    services = parse_services(args.services)
    if args.action == "custom" and not args.command:
        raise ValueError("--action custom requires --command")
    if args.build and args.action != "update":
        raise ValueError("--build is only valid with --action update")

    idle_seconds = parse_duration(args.idle_for)
    poll_seconds = parse_duration(args.poll_interval)
    max_wait_seconds = parse_optional_duration(args.max_wait)
    countdown_seconds = parse_optional_duration(args.countdown)
    verify_timeout_seconds = parse_optional_duration(args.verify_timeout)
    health_timeout_seconds = parse_duration(args.health_timeout)
    quiet_hours = parse_quiet_hours(args.quiet_hours)
    app_health_url, realtime_health_url, stable_health_url = resolve_health_urls(args)

    disconnect_clients = args.disconnect
    if disconnect_clients is None:
        disconnect_clients = "realtime" in services

    schedule_id = uuid4().hex
    deadline = now + timedelta(seconds=max_wait_seconds) if max_wait_seconds > 0 else None
    state = {
        "id": schedule_id,
        "mode": "idle",
        "action": args.action,
        "services": services,
        "created_at": now.isoformat(),
        "scheduled_at": None,
        "max_wait_seconds": max_wait_seconds,
        "deadline": deadline.isoformat() if deadline else None,
        "idle_seconds": idle_seconds,
        "poll_interval_seconds": poll_seconds,
        "countdown_seconds": countdown_seconds,
        "quiet_hours": normalize_quiet_hours(quiet_hours),
        "disconnect_clients": disconnect_clients,
        "prepare_command": args.prepare_command,
        "command": args.command,
        "compose_file": args.compose_file,
        "build": bool(args.build),
        "rollback": bool(args.rollback),
        "verify_timeout_seconds": verify_timeout_seconds,
        "health_timeout_seconds": health_timeout_seconds,
        "app_health_url": app_health_url,
        "realtime_health_url": realtime_health_url,
        "stable_health_url": stable_health_url,
        "stable_compose_file": args.stable_compose_file,
    }

    prepare_commands, apply_command = split_idle_stages(state)
    if args.dry_run:
        print(f"[maintenance] dry-run idle deployment {schedule_id}")
        print(f"  action: {args.action} services={services}")
        print(f"  idle for: {format_duration(idle_seconds)} (poll every {format_duration(poll_seconds)})")
        if deadline is not None:
            print(f"  max wait: {format_duration(max_wait_seconds)} (deadline {deadline.isoformat()})")
        else:
            print("  max wait: none")
        if countdown_seconds > 0:
            print(f"  fallback countdown: {format_duration(countdown_seconds)}")
        else:
            print("  fallback countdown: disabled (abort when max wait is reached)")
        print(f"  quiet hours: {state['quiet_hours'] or 'any'}")
        stable_display = stable_health_url or "disabled"
        print(f"  health: app={app_health_url} realtime={realtime_health_url} stable={stable_display}")
        if args.stable_compose_file:
            print(f"  stable rollback compose: {args.stable_compose_file}")
        print(f"  prepare commands: {[format_command(command) for command in prepare_commands] or None}")
        print(f"  apply command: {format_command(apply_command) if apply_command is not None else None}")
        print(
            f"  rollback on failed verification: {state['rollback']} "
            f"(verify timeout {format_duration(verify_timeout_seconds)})"
        )
        snapshot = await probe_health(
            app_health_url,
            realtime_health_url,
            health_timeout_seconds,
            stable_health_url,
        )
        print(f"  health now: {snapshot.reason}")
        return 0

    redis_url = resolve_redis_url(args)
    ttl_seconds = max_wait_seconds + countdown_seconds + STATE_TTL_BUFFER_SECONDS if max_wait_seconds > 0 else None
    redis = Redis.from_url(redis_url, decode_responses=True)
    try:
        existing = load_state(await redis.get(STATE_KEY))
        if existing is not None:
            raise ValueError("a maintenance schedule already exists; run `cancel` first")
        await redis.set(STATE_KEY, json.dumps(state), ex=ttl_seconds)
    finally:
        await redis.aclose()

    print(f"[maintenance] scheduled idle deployment {schedule_id}", flush=True)
    print(f"  action: {args.action} services={services}", flush=True)
    print(f"  idle for: {format_duration(idle_seconds)} (poll every {format_duration(poll_seconds)})", flush=True)
    if deadline is not None:
        print(
            f"  deadline: {deadline.strftime('%Y-%m-%d %H:%M:%S %z')} (max wait {format_duration(max_wait_seconds)})",
            flush=True,
        )
    else:
        print("  deadline: none (wait until idle)", flush=True)
    stable_display = stable_health_url or "disabled"
    print(f"  health: app={app_health_url} realtime={realtime_health_url} stable={stable_display}", flush=True)

    if args.detach:
        return _detach_worker(schedule_id, redis_url)
    return await run_worker(redis_url, schedule_id)


def _detach_worker(schedule_id: str, redis_url: str) -> int:
    _DETACHED_LOG.parent.mkdir(parents=True, exist_ok=True)
    command = [sys.executable, str(Path(__file__).resolve()), "--worker", schedule_id]
    popen_kwargs: dict[str, Any] = {
        "stdin": subprocess.DEVNULL,
        "stdout": None,
        "stderr": subprocess.STDOUT,
        "cwd": str(_ROOT_DIR),
        "env": {**os.environ, "MAINTENANCE_REDIS_URL": redis_url},
    }
    if os.name == "nt":
        popen_kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.DETACHED_PROCESS
    else:
        popen_kwargs["start_new_session"] = True

    with _DETACHED_LOG.open("ab") as log_file:
        popen_kwargs["stdout"] = log_file
        process = subprocess.Popen(command, **popen_kwargs)  # noqa: S603

    print(f"[maintenance] detached worker pid={process.pid} log={_DETACHED_LOG}", flush=True)
    return 0


async def _print_idle_status(state: dict[str, Any]) -> int:
    now = datetime.now().astimezone()
    print(f"  mode: idle ({state.get('action')} services={state.get('services')})")
    print(f"  created: {state.get('created_at')}")
    idle_seconds = int(state.get("idle_seconds", 0))
    poll_seconds = int(state.get("poll_interval_seconds", 0))
    print(f"  idle for: {format_duration(idle_seconds)} (poll every {format_duration(poll_seconds)})")
    deadline_raw = state.get("deadline")
    if deadline_raw:
        deadline = datetime.fromisoformat(str(deadline_raw))
        remaining = (deadline - now).total_seconds()
        print(f"  deadline: {deadline.strftime('%Y-%m-%d %H:%M:%S %z')} ({format_duration(remaining)} remaining)")
    else:
        print("  deadline: none")
    countdown_seconds = int(state.get("countdown_seconds", 0))
    fallback = format_duration(countdown_seconds) if countdown_seconds > 0 else "disabled"
    print(f"  fallback countdown: {fallback}")
    print(f"  quiet hours: {state.get('quiet_hours') or 'any'}")
    print(f"  disconnect_clients={state.get('disconnect_clients')}")
    if state.get("rollback") is not None:
        print(f"  rollback: {state.get('rollback')} (verify timeout {state.get('verify_timeout_seconds')}s)")
    if prepare_command := state.get("prepare_command"):
        print(f"  prepare command: {prepare_command}")
    if command := state.get("command"):
        print(f"  command: {command}")
    scheduled_at = state.get("scheduled_at")
    if scheduled_at:
        target = datetime.fromisoformat(str(scheduled_at))
        remaining = (target - now).total_seconds()
        print(
            f"  degraded countdown: at {target.strftime('%Y-%m-%d %H:%M:%S %z')} "
            f"({format_duration(remaining)} remaining)"
        )
    stable_url = str(state.get("stable_health_url") or "")
    if stable_url:
        print(f"  stable health: {stable_url}")
    if state.get("stable_compose_file"):
        print(f"  stable rollback compose: {state.get('stable_compose_file')}")
    app_url = str(state.get("app_health_url") or "")
    realtime_url = str(state.get("realtime_health_url") or "")
    if app_url and realtime_url:
        timeout = float(state.get("health_timeout_seconds", DEFAULT_HEALTH_TIMEOUT_SECONDS))
        snapshot = await probe_health(app_url, realtime_url, timeout, stable_url or None)
        print(f"  health now: {snapshot.reason}")
    return 0


async def status_command(args: argparse.Namespace) -> int:
    redis_url = resolve_redis_url(args)
    redis = Redis.from_url(redis_url, decode_responses=True)
    try:
        state = load_state(await redis.get(STATE_KEY))
        worker_alive = state is not None and await is_worker_alive(redis, str(state.get("id")))
    finally:
        await redis.aclose()

    if state is None:
        print("[maintenance] no scheduled maintenance window")
        return 1

    print(f"[maintenance] schedule {state.get('id')}")
    print(f"  worker: {'running' if worker_alive else 'not running'}")
    if state.get("mode") == "idle":
        return await _print_idle_status(state)

    target = datetime.fromisoformat(str(state["scheduled_at"]))
    remaining = (target - datetime.now(target.tzinfo)).total_seconds()
    print(f"  at: {target.strftime('%Y-%m-%d %H:%M:%S %z')} ({format_duration(remaining)} remaining)")
    print(f"  action: {state.get('action')} services={state.get('services')}")
    print(f"  disconnect_clients={state.get('disconnect_clients')}")
    if command := state.get("command"):
        print(f"  command: {command}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="maintenance.py",
        description="Broadcast a server shutdown countdown to lazer clients and schedule maintenance actions.",
    )
    subparsers = parser.add_subparsers(dest="command_name", required=True)

    schedule_parser = subparsers.add_parser(
        "schedule",
        help="schedule a maintenance window and countdown",
        description=(
            "Publish a server_maintenance IPC notice to realtime and optionally wait until the deadline "
            "to restart/update/stop services. With --detach the waiting worker runs in the background."
        ),
    )
    time_group = schedule_parser.add_mutually_exclusive_group(required=True)
    time_group.add_argument("--in", dest="in_duration", metavar="DURATION", help="delay: 30s, 10m, 1h30m, 1d")
    time_group.add_argument("--at", metavar="TIME", help="local start time: HH:MM or ISO 8601 datetime")
    schedule_parser.add_argument(
        "--action",
        choices=ACTIONS,
        default="notify",
        help="what to run at the deadline (default: notify only, no service action)",
    )
    schedule_parser.add_argument(
        "--services",
        default=",".join(DEFAULT_SERVICES),
        help="comma-separated docker compose services (default: app,realtime)",
    )
    schedule_parser.add_argument("--command", help="shell command to execute at the deadline (required for custom)")
    schedule_parser.add_argument("--compose-file", help="path passed to docker compose -f")
    schedule_parser.add_argument(
        "--build",
        action="store_true",
        help="for update, run docker compose build instead of pull",
    )
    schedule_parser.add_argument(
        "--disconnect",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="ask realtime to send ServerShuttingDown to hub clients at the deadline",
    )
    schedule_parser.add_argument("--detach", action="store_true", help="run the deadline worker in the background")
    schedule_parser.add_argument("--dry-run", action="store_true", help="print the plan without touching Redis")
    schedule_parser.add_argument("--redis-url", help="override REDIS_URL")
    schedule_parser.set_defaults(handler=schedule_command)

    idle_parser = subparsers.add_parser(
        "idle-update",
        help="wait until no players are online, then deploy/update services",
        description=(
            "Poll the app and realtime health endpoints until the service has stayed idle (no players, "
            "multiplayer rooms or websocket connections) for --idle-for, then run the update under a "
            "Redis lock. When --max-wait expires, fall back to a visible shutdown countdown before updating."
        ),
    )
    idle_parser.add_argument(
        "--action",
        choices=IDLE_ACTIONS,
        default="update",
        help="what to run once idle (default: update)",
    )
    idle_parser.add_argument(
        "--services",
        default=",".join(DEFAULT_SERVICES),
        help="comma-separated docker compose services (default: app,realtime)",
    )
    idle_parser.add_argument(
        "--idle-for",
        default="5m",
        metavar="DURATION",
        help="how long the service must stay continuously idle (default: 5m)",
    )
    idle_parser.add_argument(
        "--poll-interval",
        default="30s",
        metavar="DURATION",
        help="health polling interval while waiting (default: 30s)",
    )
    idle_parser.add_argument(
        "--max-wait",
        default="24h",
        metavar="DURATION",
        help="maximum time to wait for an idle window; 0 waits forever (default: 24h)",
    )
    idle_parser.add_argument(
        "--countdown",
        default="5m",
        metavar="DURATION",
        help="shutdown countdown used when --max-wait expires; 0 aborts instead (default: 5m)",
    )
    idle_parser.add_argument(
        "--quiet-hours",
        metavar="HH:MM-HH:MM",
        help="only deploy inside this local time window, e.g. 02:00-06:00",
    )
    idle_parser.add_argument(
        "--prepare-command",
        help="shell command run once idle to prepare the deployment, before the apply step",
    )
    idle_parser.add_argument("--command", help="shell command run as the apply step (overrides the built-in action)")
    idle_parser.add_argument("--compose-file", help="path passed to docker compose -f")
    idle_parser.add_argument(
        "--build",
        action="store_true",
        help="for update, use docker compose build instead of pull",
    )
    idle_parser.add_argument(
        "--disconnect",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="ask realtime to send ServerShuttingDown when the fallback countdown expires",
    )
    idle_parser.add_argument(
        "--rollback",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="restore the previous images when health verification fails after update (default: on)",
    )
    idle_parser.add_argument(
        "--verify-timeout",
        default="2m",
        metavar="DURATION",
        help="post-update health verification timeout; 0 disables verification (default: 2m)",
    )
    idle_parser.add_argument(
        "--health-timeout",
        default="5s",
        metavar="DURATION",
        help="per-request health probe timeout (default: 5s)",
    )
    idle_parser.add_argument(
        "--health-base-url",
        help="base URL for /health and /realtime-health (default: SERVER_URL)",
    )
    idle_parser.add_argument("--app-health-url", help="override the app health endpoint (default: <base>/health)")
    idle_parser.add_argument(
        "--realtime-health-url",
        help="override the realtime health endpoint (default: <base>/realtime-health)",
    )
    idle_parser.add_argument(
        "--stable-health-url",
        help="health endpoint of g0v0.Server.Stable (e.g. http://127.0.0.1:18001/health); "
        "when set, its counters are included in idle detection and health verification",
    )
    idle_parser.add_argument(
        "--stable-compose-file",
        help="compose file of g0v0.Server.Stable; when set, the stable service is snapshotted and rolled back too",
    )
    idle_parser.add_argument("--detach", action="store_true", help="run the idle waiter in the background")
    idle_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the plan and current health without touching Redis",
    )
    idle_parser.add_argument("--redis-url", help="override REDIS_URL")
    idle_parser.set_defaults(handler=idle_update_command)

    cancel_parser = subparsers.add_parser("cancel", help="cancel the current countdown and scheduled action")
    cancel_parser.add_argument("--redis-url", help="override REDIS_URL")
    cancel_parser.set_defaults(handler=cancel_schedule_cli)

    status_parser = subparsers.add_parser("status", help="show the scheduled maintenance window")
    status_parser.add_argument("--redis-url", help="override REDIS_URL")
    status_parser.set_defaults(handler=status_command)

    return parser


async def cancel_schedule_cli(args: argparse.Namespace) -> int:
    return await cancel_schedule(resolve_redis_url(args))


def _worker_main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="maintenance.py --worker")
    parser.add_argument("schedule_id")
    parser.add_argument("--redis-url", default=None)
    args = parser.parse_args(argv)
    redis_url = resolve_redis_url(args)
    try:
        return asyncio.run(run_worker(redis_url, args.schedule_id))
    except KeyboardInterrupt:
        asyncio.run(cancel_schedule(redis_url))
        return 130


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] == "--worker":
        return _worker_main(argv[1:])

    parser = build_parser()
    args = parser.parse_args(argv)
    redis_url: str = resolve_redis_url(args)

    try:
        return asyncio.run(args.handler(args))
    except KeyboardInterrupt:
        if args.command_name in ("schedule", "idle-update"):
            asyncio.run(cancel_schedule(redis_url))
        return 130
    except ValueError as exc:
        print(f"[maintenance] error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
