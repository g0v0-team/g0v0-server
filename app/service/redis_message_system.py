"""Redis-based real-time messaging system.

- Messages are committed to SQL before they are cached and published
- Drain pending messages from older workers
- Supports message state synchronization and failure recovery
"""

import asyncio
from datetime import datetime, timedelta
import json
from typing import Any

from app.database import ChatMessageDict
from app.database._base import is_duplicate_key
from app.database.chat import ChatMessage, ChatMessageCounter, ChatMessageModel, MessageType
from app.database.user import User, UserModel
from app.dependencies.database import get_redis_message, with_db
from app.helpers import as_utc, bg_tasks, safe_json_dumps, scan_keys
from app.log import logger

from sqlalchemy.exc import IntegrityError
from sqlmodel import col, func, select
from sqlmodel.ext.asyncio.session import AsyncSession

MESSAGE_COUNTER = "global_message_id_counter"
_SYNC_COUNTER = """
local current = tonumber(redis.call('GET', KEYS[1]) or '0')
if ARGV[3] == 'claim' and current >= tonumber(ARGV[1]) then
    return 0
end
local last_id = math.max(current, tonumber(ARGV[1])) + tonumber(ARGV[2])
redis.call('SET', KEYS[1], last_id)
return last_id
"""


class RedisMessageSystem:
    """Redis messaging system.

    Provides real-time chat messaging with Redis caching
    and periodic database persistence.
    """

    def __init__(self):
        self.redis: Any = get_redis_message()
        self._batch_timer: asyncio.Task | None = None
        self._running = False
        self.batch_interval = 5.0  # Batch storage every 5 seconds
        self.max_batch_size = 100  # Max 100 messages per batch

    async def send_message(
        self,
        channel_id: int,
        user: User,
        content: str,
        is_action: bool = False,
        user_uuid: str | None = None,
    ) -> "ChatMessageDict":
        """Commit the message and cache it for real-time delivery.

        Args:
            channel_id: Channel ID.
            user: Sender user.
            content: Message content.
            is_action: Whether the message is an action.
            user_uuid: User UUID.

        Returns:
            ChatMessageDict: Message response object.
        """
        user_id = user.id
        if not user_id:
            raise ValueError("User ID is required")

        timestamp = datetime.now()
        message_type = MessageType.ACTION if is_action else MessageType.PLAIN
        async with with_db() as session:
            user_resp = await UserModel.transform(user, session=session, includes=User.LIST_INCLUDES)
            message = ChatMessage(
                channel_id=channel_id,
                sender_id=user_id,
                content=content,
                timestamp=timestamp,
                type=message_type,
                uuid=user_uuid or None,
            )
            message_id = await self.save_message(session, message)

        # Prepare message data
        message_data: "ChatMessageDict" = {
            "message_id": message_id,
            "channel_id": channel_id,
            "sender_id": user_id,
            "content": content,
            "timestamp": timestamp,
            "type": message_type,
            "uuid": user_uuid or "",
            "is_action": is_action,
        }

        await self._store_to_redis(message_id, channel_id, message_data)
        message_data["sender"] = user_resp

        logger.info(f"Message {message_id} saved for channel {channel_id}")
        return message_data

    async def get_messages(
        self, channel_id: int, limit: int = 50, since: int = 0, until: int | None = None
    ) -> list[ChatMessageDict]:
        """Get channel messages - prioritize fetching from Redis.

        Args:
            channel_id: Channel ID.
            limit: Message count limit.
            since: Starting message ID.
            until: Exclusive upper message ID bound.

        Returns:
            List[ChatMessageDict]: Message list.
        """
        messages: list["ChatMessageDict"] = []

        try:
            # Get latest messages from Redis
            redis_messages = await self._get_from_redis(channel_id, limit, since, until)

            # Build response object for each message
            async with with_db() as session:
                for msg_data in redis_messages:
                    # Get sender info
                    sender = await session.get(User, msg_data["sender_id"])
                    if sender:
                        user_resp = await UserModel.transform(sender, includes=User.LIST_INCLUDES)

                        from app.database.chat import ChatMessageDict

                        message_resp: ChatMessageDict = {
                            "message_id": msg_data["message_id"],
                            "channel_id": msg_data["channel_id"],
                            "content": msg_data["content"],
                            "timestamp": datetime.fromisoformat(msg_data["timestamp"]),  # pyright: ignore[reportArgumentType]
                            "sender_id": msg_data["sender_id"],
                            "sender": user_resp,
                            "is_action": msg_data["type"] == MessageType.ACTION.value,
                            "uuid": msg_data.get("uuid") or None,
                            "type": MessageType(msg_data["type"]),
                        }
                        messages.append(message_resp)

        except Exception as e:
            logger.error(f"Failed to get messages from Redis: {e}")

        # Even a full Redis page may omit bot replies and initial PMs written directly to SQL.
        persisted = await self._get_from_database_only(channel_id, limit, since, until)
        by_id = {message["message_id"]: message for message in persisted}
        by_id.update({message["message_id"]: message for message in messages})
        newest_first = until is not None or since == 0
        ids = sorted(by_id, reverse=newest_first)[:limit]
        if newest_first:
            ids.reverse()
        return [by_id[message_id] for message_id in ids]

    async def save_message(self, session: AsyncSession, message: ChatMessage) -> int:
        """Reserve an ID shared with legacy workers and commit before publishing."""
        channel_id = message.channel_id
        counter, committed = await self._get_counter(session)
        # Normally let MySQL coordinate AUTO_INCREMENT with Realtime. Only jump
        # ahead explicitly when a legacy reservation is still outstanding.
        if counter.last_id > committed + 1:
            message.message_id = counter.last_id
        retry_floor = None
        try:
            async with session.begin_nested() as savepoint:
                session.add(message)
                await session.flush()
                if message.message_id != counter.last_id:
                    # Realtime advanced AUTO_INCREMENT. Claim the generated ID only
                    # if no legacy INCR has reached it during the insert.
                    claimed = await self.redis.eval(_SYNC_COUNTER, 1, MESSAGE_COUNTER, message.message_id, 0, "claim")
                    if not claimed:
                        retry_floor = message.message_id
                        await savepoint.rollback()
        except IntegrityError as exc:
            if not is_duplicate_key(exc):
                raise
            # Realtime may have claimed this ID through AUTO_INCREMENT. Use a current
            # locking read to see its insert even under MySQL REPEATABLE READ.
            retry_floor = (
                await session.exec(
                    select(col(ChatMessage.message_id))
                    .order_by(col(ChatMessage.message_id).desc())
                    .limit(1)
                    .with_for_update()
                )
            ).first() or 0
        if retry_floor is not None:
            message.message_id = await self.redis.eval(
                _SYNC_COUNTER, 1, MESSAGE_COUNTER, max(counter.last_id, retry_floor), 1
            )
            session.add(message)
            await session.flush()
        message_id = message.message_id
        counter.last_id = message_id
        await session.commit()
        # The message is durable. A cache failure must not make a caller retry the insert.
        try:
            await self.redis.eval(_SYNC_COUNTER, 1, MESSAGE_COUNTER, message_id, 0)
            await self.redis.set(f"channel:{channel_id}:last_msg_id", message_id)
        except Exception as exc:
            logger.warning(f"Failed to update Redis markers for message {message_id}: {exc}")
        return message_id

    async def _store_to_redis(self, message_id: int, channel_id: int, message_data: ChatMessageDict):
        """Store message to Redis."""
        try:
            # A pending legacy payload may outlive the Redis counter.
            stored = await self.redis.set(
                f"msg:{channel_id}:{message_id}",
                safe_json_dumps(message_data),
                ex=604800,  # 7-day expiration
                nx=True,
            )
            if not stored:
                return

            # Add to channel message list (sorted by time)
            channel_messages_key = f"channel:{channel_id}:messages"

            # Check and clean up wrong type keys
            try:
                key_type = await self.redis.type(channel_messages_key)
                if key_type not in ("none", "zset"):
                    logger.warning(f"Deleting Redis key {channel_messages_key} with wrong type: {key_type}")
                    await self.redis.delete(channel_messages_key)
            except Exception as type_check_error:
                logger.warning(f"Failed to check key type for {channel_messages_key}: {type_check_error}")
                await self.redis.delete(channel_messages_key)

            # Add to channel message list (sorted set)
            await self.redis.zadd(
                channel_messages_key,
                mapping={f"msg:{channel_id}:{message_id}": message_id},
            )

            # Keep channel message list size (max 1000)
            await self.redis.zremrangebyrank(channel_messages_key, 0, -1001)

        except Exception as e:
            logger.warning(f"Failed to cache committed message {message_id}: {e}")

    async def _get_from_redis(
        self, channel_id: int, limit: int, since: int, until: int | None
    ) -> list[ChatMessageDict]:
        """Get messages from Redis."""
        try:
            # Get message key list, sorted by message ID
            if until is not None:
                message_keys = await self.redis.zrevrangebyscore(
                    f"channel:{channel_id}:messages", f"({until}", f"({since}", start=0, num=limit
                )
            elif since > 0:
                # Get messages after specified ID (ascending order)
                message_keys = await self.redis.zrangebyscore(
                    f"channel:{channel_id}:messages",
                    since + 1,
                    "+inf",
                    start=0,
                    num=limit,
                )
            else:
                # Get latest messages (reverse order, then reverse)
                message_keys = await self.redis.zrevrange(f"channel:{channel_id}:messages", 0, limit - 1)

            messages = []
            for key in message_keys:
                # Get message data (JSON string)
                raw_data = await self.redis.get(key)
                if raw_data:
                    try:
                        # Parse JSON string to dict
                        message_data = json.loads(raw_data)
                        messages.append(message_data)
                    except json.JSONDecodeError as e:
                        logger.error(f"Failed to decode message JSON from {key}: {e}")
                        continue

            return messages

        except Exception as e:
            logger.error(f"Failed to get messages from Redis: {e}")
            return []

    async def _get_from_database_only(
        self, channel_id: int, limit: int, since: int, until: int | None
    ) -> list[ChatMessageDict]:
        """Get messages from database only (fallback)."""
        try:
            async with with_db() as session:
                query = select(ChatMessage).where(ChatMessage.channel_id == channel_id)

                if since > 0:
                    query = query.where(col(ChatMessage.message_id) > since)
                if until is not None:
                    query = query.where(col(ChatMessage.message_id) < until)
                message_id = col(ChatMessage.message_id)
                order = message_id.asc() if since > 0 and until is None else message_id.desc()
                messages = (await session.exec(query.order_by(order).limit(limit))).all()

                return await ChatMessageModel.transform_many(messages, includes=["sender"])

        except Exception as e:
            logger.error(f"Failed to get messages from database: {e}")
            return []

    async def _batch_persist_to_database(self):
        """Drain messages queued by older workers during a rolling upgrade."""
        logger.info("Starting batch persistence to database")

        while self._running:
            try:
                # Get pending messages
                message_keys = []
                for _ in range(self.max_batch_size):
                    key = await self.redis.brpop("pending_messages", timeout=1)
                    if key:
                        # key is a (queue_name, value) tuple
                        _, value = key
                        message_keys.append(value)
                    else:
                        break

                if message_keys:
                    await self._process_message_batch(message_keys)
                else:
                    await asyncio.sleep(self.batch_interval)

            except Exception as e:
                logger.error(f"Error in batch persistence: {e}")
                await asyncio.sleep(1)

        logger.info("Stopped batch persistence to database")

    async def _process_message_batch(self, message_keys: list[str]):
        """Process message batch."""
        async with with_db() as session:
            for key in message_keys:
                try:
                    # Parse channel ID and message ID
                    channel_id, message_id = map(int, key.split(":"))

                    # Get message data from Redis (JSON string)
                    raw_data = await self.redis.get(f"msg:{channel_id}:{message_id}")

                    if not raw_data:
                        continue

                    # Parse JSON string to dict
                    try:
                        message_data = json.loads(raw_data)
                    except json.JSONDecodeError as e:
                        logger.error(f"Failed to decode message JSON for {channel_id}:{message_id}: {e}")
                        continue

                    existing = await session.get(ChatMessage, message_id)
                    db_message = ChatMessage(
                        channel_id=int(message_data["channel_id"]),
                        sender_id=int(message_data["sender_id"]),
                        content=message_data["content"],
                        timestamp=datetime.fromisoformat(message_data["timestamp"]),
                        type=MessageType(message_data["type"]),
                        uuid=message_data.get("uuid") or None,
                    )

                    if existing is not None:
                        # A legacy reservation may already belong to a different SQL message.
                        if (
                            existing.channel_id == db_message.channel_id
                            and existing.sender_id == db_message.sender_id
                            and existing.content == db_message.content
                            and existing.type == db_message.type
                            and existing.uuid == db_message.uuid
                            and self._same_timestamp(existing.timestamp, db_message.timestamp)
                        ):
                            continue
                        new_id = await self.save_message(session, db_message)
                        logger.warning(f"Recovered queued message {message_id} under ID {new_id}")
                        old_key = f"msg:{channel_id}:{message_id}"
                        await self.redis.zrem(f"channel:{channel_id}:messages", old_key)
                        await self.redis.delete(old_key)
                        message_data["message_id"] = new_id
                        await self._store_to_redis(new_id, channel_id, message_data)
                        continue

                    db_message.message_id = message_id
                    session.add(db_message)

                    logger.debug(f"Message {message_id} persisted to database")

                except Exception as e:
                    logger.error(f"Failed to process message {key}: {e}")

            # Commit batch
            try:
                await session.commit()
                logger.info(f"Batch of {len(message_keys)} messages committed to database")
            except Exception as e:
                logger.error(f"Failed to commit message batch: {e}")
                await session.rollback()

    @staticmethod
    def _same_timestamp(stored: datetime, queued: datetime) -> bool:
        # MySQL DATETIME(0) can round up, while other backends truncate fractional seconds.
        stored, queued = as_utc(stored), as_utc(queued)
        if stored == queued or stored == queued.replace(microsecond=0):
            return True
        return stored == (queued + timedelta(milliseconds=500)).replace(microsecond=0)

    def start(self):
        """Start the system."""
        if not self._running:
            self._running = True
            self._batch_timer = asyncio.create_task(self._batch_persist_to_database())
            bg_tasks.add_task(self._cleanup_redis_keys)
            bg_tasks.add_task(self._warm_message_counter)
            # Start periodic cleanup task
            bg_tasks.add_task(self._periodic_cleanup)
            logger.info("Redis message system started")

    async def _warm_message_counter(self):
        try:
            async with with_db() as session:
                await self._get_counter(session, reserve=False)
                await session.commit()
        except Exception as e:
            logger.error(f"Failed to initialize message counter: {e}")

    async def _get_counter(self, session: AsyncSession, *, reserve: bool = True) -> tuple[ChatMessageCounter, int]:
        counter = (
            await session.exec(select(ChatMessageCounter).where(ChatMessageCounter.id == 1).with_for_update())
        ).one()
        committed = (await session.exec(select(func.max(ChatMessage.message_id)))).one() or 0
        counter.last_id = await self.redis.eval(
            _SYNC_COUNTER, 1, MESSAGE_COUNTER, max(counter.last_id, committed), int(reserve)
        )
        return counter, committed

    async def _cleanup_redis_keys(self):
        """Clean up potentially problematic Redis keys."""
        try:
            # Scan all channel:*:messages keys and check types
            keys_pattern = "channel:*:messages"
            keys = await scan_keys(self.redis, keys_pattern)

            fixed_count = 0
            for key in keys:
                try:
                    key_type = await self.redis.type(key)
                    if key_type == "none":
                        # Key doesn't exist, normal case
                        continue
                    elif key_type != "zset":
                        logger.warning(f"Cleaning up Redis key {key} with wrong type: {key_type}")
                        await self.redis.delete(key)

                        # Verify deletion was successful
                        verify_type = await self.redis.type(key)
                        if verify_type != "none":
                            logger.error(f"Failed to delete problematic key {key}, trying unlink...")
                            await self.redis.unlink(key)

                        fixed_count += 1
                except Exception as cleanup_error:
                    logger.warning(f"Failed to cleanup key {key}: {cleanup_error}")
                    # Force delete problematic key
                    try:
                        await self.redis.delete(key)
                        fixed_count += 1
                    except Exception:
                        try:
                            await self.redis.unlink(key)
                            fixed_count += 1
                        except Exception as final_error:
                            logger.error(f"Critical: Unable to clear problematic key {key}: {final_error}")

            if fixed_count > 0:
                logger.info(f"Redis keys cleanup completed, fixed {fixed_count} keys")
            else:
                logger.debug("Redis keys cleanup completed, no issues found")

        except Exception as e:
            logger.error(f"Failed to cleanup Redis keys: {e}")

    async def _periodic_cleanup(self):
        """Periodic cleanup task."""
        while self._running:
            try:
                # Execute cleanup every 5 minutes
                await asyncio.sleep(300)
                if not self._running:
                    break

                logger.debug("Running periodic Redis keys cleanup...")
                await self._cleanup_redis_keys()

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Periodic cleanup error: {e}")
                # Wait 1 minute before retry on error
                await asyncio.sleep(60)

    def stop(self):
        """Stop the system."""
        if self._running:
            self._running = False
            if self._batch_timer:
                self._batch_timer.cancel()
                self._batch_timer = None
            logger.info("Redis message system stopped")


# Global message system instance
redis_message_system = RedisMessageSystem()
