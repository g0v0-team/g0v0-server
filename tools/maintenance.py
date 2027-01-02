#!/usr/bin/env python3
"""Schedule maintenance windows and drive the lazer server shutdown notification.

The lazer client shows ``ServerShutdownNotification`` when a multiplayer room
contains a ``ServerShuttingDownCountdown``. Only the realtime server can push
that room state, so this tool publishes a ``server_maintenance`` IPC notice to
``g0v0:ipc:realtime`` and keeps the schedule in Redis for ``status``/``cancel``.

Examples:
    uv run python tools/maintenance.py schedule --in 10m --action update
    uv run python tools/maintenance.py schedule --at 03:00 --action stop --services app,realtime --detach
    uv run python tools/maintenance.py status
    uv run python tools/maintenance.py cancel
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timedelta
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Any
from uuid import uuid4

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from app.config import settings

from redis.asyncio import Redis

IPC_CHANNEL = "g0v0:ipc:realtime"
IPC_SOURCE_SERVER = "lazer"
NOTICE_NAME = "server_maintenance"
STATE_KEY = "g0v0:maintenance"
STATE_TTL_BUFFER_SECONDS = 3600
DEFAULT_SERVICES = ("app", "realtime")
ACTIONS = ("notify", "restart", "update", "stop", "custom")

_DURATION_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400}
_DURATION_PART_RE = re.compile(r"\s*(\d+)\s*([smhd])\s*", re.IGNORECASE)
_TIME_ONLY_RE = re.compile(r"\d{1,2}:\d{2}(?::\d{2})?")
_ROOT_DIR = Path(__file__).resolve().parent.parent
_DETACHED_LOG = _ROOT_DIR / "logs" / "maintenance.log"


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


def build_action_command(state: dict[str, Any]) -> list[str] | str | None:
    action = state.get("action")
    if action == "notify":
        return None

    if command := state.get("command"):
        return str(command)

    services = [str(service) for service in state.get("services", [])]
    compose = ["docker", "compose"]
    if compose_file := state.get("compose_file"):
        compose.extend(["-f", str(compose_file)])

    if action == "restart":
        return [*compose, "restart", *services]
    if action == "stop":
        return [*compose, "stop", *services]
    if action == "update":
        subcommand = "build" if state.get("build") else "pull"
        return f"{_shell_join([*compose, subcommand, *services])} && {_shell_join([*compose, 'up', '-d', *services])}"

    raise ValueError(f"unsupported maintenance action: {action!r}")


def _shell_join(parts: list[str]) -> str:
    return " ".join(f'"{part}"' if " " in part else part for part in parts)


def run_command(command: list[str] | str) -> int:
    print(f"[maintenance] running: {command if isinstance(command, str) else _shell_join(command)}", flush=True)
    if isinstance(command, str):
        completed = subprocess.run(command, shell=True, check=False)  # noqa: S602
    else:
        completed = subprocess.run(command, shell=False, check=False)  # noqa: S603
    return completed.returncode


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


async def run_worker(redis_url: str, schedule_id: str) -> int:
    redis = Redis.from_url(redis_url, decode_responses=True)
    try:
        state = load_state(await redis.get(STATE_KEY))
        if state is None or state.get("id") != schedule_id:
            print("[maintenance] schedule is no longer active; nothing to do", flush=True)
            return 0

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
            await redis.delete(STATE_KEY)
            return 0

        print(f"[maintenance] countdown finished; executing {state.get('action')}", flush=True)
        returncode = run_command(command)
        if returncode != 0:
            print(f"[maintenance] maintenance command exited with status {returncode}", file=sys.stderr, flush=True)
        await redis.delete(STATE_KEY)
        return returncode
    finally:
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


async def status_command(args: argparse.Namespace) -> int:
    redis_url = resolve_redis_url(args)
    redis = Redis.from_url(redis_url, decode_responses=True)
    try:
        state = load_state(await redis.get(STATE_KEY))
    finally:
        await redis.aclose()

    if state is None:
        print("[maintenance] no scheduled maintenance window")
        return 1

    target = datetime.fromisoformat(str(state["scheduled_at"]))
    remaining = (target - datetime.now(target.tzinfo)).total_seconds()
    print(f"[maintenance] schedule {state.get('id')}")
    print(f"  at: {target.strftime('%Y-%m-%d %H:%M:%S %z')} ({format_duration(remaining)} remaining)")
    print(f"  action: {state.get('action')} services={state.get('services')}")
    print(f"  disconnect_clients={state.get('disconnect_clients')}")
    if state.get("command"):
        print(f"  command: {state.get('command')}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="maintenance.py",
        description="Broadcast a server shutdown countdown to lazer clients and schedule a maintenance action.",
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
        if args.command_name == "schedule":
            return asyncio.run(args.handler(args))
        return asyncio.run(args.handler(args))
    except KeyboardInterrupt:
        if args.command_name == "schedule":
            asyncio.run(cancel_schedule(redis_url))
        return 130
    except ValueError as exc:
        print(f"[maintenance] error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
