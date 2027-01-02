"""Redis-based real-time messaging system.

- Messages are immediately stored in Redis and returned in real-time
- Periodic batch storage to database
- Supports message state synchronization and failure recovery
"""

import asyncio
from datetime import datetime
import json
from typing import Any

from app.database import ChatMessageDict
from app.database.chat import ChatMessage, ChatMessageModel, MessageType
from app.database.user import User, UserModel
from app.dependencies.database import get_redis_message, with_db
from app.helpers import bg_tasks, safe_json_dumps, scan_keys
from app.log import logger

MESSAGE_COUNTER = "global_message_id_counter"
_INCREMENT_IF_PRESENT = """
if redis.call('EXISTS', KEYS[1]) == 1 then
    return redis.call('INCR', KEYS[1])
end
return nil
"""


class RedisMessageSystem:
    """Redis messaging system.

    Provides real-time chat messaging with Redis caching
    and periodic database persistence.
    """

    def __init__(self):
        self.redis: Any = get_redis_message()
        self._counter_lock = asyncio.Lock()
        self._counter_ready = False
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
        """Send message - store to Redis immediately and return.

        Args:
            channel_id: Channel ID.
            user: Sender user.
            content: Message content.
            is_action: Whether the message is an action.
            user_uuid: User UUID.

        Returns:
            ChatMessage: Message response object.
        """
        # Generate message ID and timestamp
        message_id = await self.allocate_message_id(channel_id)
        timestamp = datetime.now()

        # Ensure user ID exists
        if not user.id:
            raise ValueError("User ID is required")

        # Prepare message data
        message_data: "ChatMessageDict" = {
            "message_id": message_id,
            "channel_id": channel_id,
            "sender_id": user.id,
            "content": content,
            "timestamp": timestamp,
            "type": MessageType.ACTION if is_action else MessageType.PLAIN,
            "uuid": user_uuid or "",
            "is_action": is_action,
        }

        # Store to Redis immediately
        await self._store_to_redis(message_id, channel_id, message_data)

        # Create response object
        async with with_db() as session:
            user_resp = await UserModel.transform(user, session=session, includes=User.LIST_INCLUDES)
            message_data["sender"] = user_resp

        logger.info(f"Message {message_id} sent to Redis cache for channel {channel_id}")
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

    async def allocate_message_id(self, channel_id: int) -> int:
        """Reserve a global ID for both queued messages and direct database writes."""
        if not self._counter_ready:
            await self._initialize_message_counter()
        # A bare INCR would silently restart at 1 if Redis lost the key.
        while (message_id := await self.redis.eval(_INCREMENT_IF_PRESENT, 1, MESSAGE_COUNTER)) is None:
            await self._initialize_message_counter()

        # Also update channel's last message ID for client state sync
        await self.redis.set(f"channel:{channel_id}:last_msg_id", message_id)

        return message_id

    async def _store_to_redis(self, message_id: int, channel_id: int, message_data: ChatMessageDict):
        """Store message to Redis."""
        try:
            # Store message data as JSON string
            await self.redis.set(
                f"msg:{channel_id}:{message_id}",
                safe_json_dumps(message_data),
                ex=604800,  # 7-day expiration
            )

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

            await self.redis.lpush("pending_messages", f"{channel_id}:{message_id}")
            logger.debug(f"Message {message_id} added to persistence queue")

        except Exception as e:
            logger.error(f"Failed to store message to Redis: {e}")
            raise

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
                from sqlmodel import col, select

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
        """Batch persist messages to database."""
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

                    # Check if message already exists in database
                    existing = await session.get(ChatMessage, int(message_id))
                    if existing:
                        continue

                    # Create database message - using Redis generated positive ID
                    db_message = ChatMessage(
                        message_id=int(message_id),  # Use Redis system generated positive ID
                        channel_id=int(message_data["channel_id"]),
                        sender_id=int(message_data["sender_id"]),
                        content=message_data["content"],
                        timestamp=datetime.fromisoformat(message_data["timestamp"]),
                        type=MessageType(message_data["type"]),
                        uuid=message_data.get("uuid") or None,
                    )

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
            await self._initialize_message_counter()
        except Exception as e:
            logger.error(f"Failed to initialize message counter: {e}")

    async def _initialize_message_counter(self):
        """Synchronize the counter at startup and after Redis loses the key."""
        from sqlmodel import func, select

        async with self._counter_lock:
            if self._counter_ready and await self.redis.exists(MESSAGE_COUNTER):
                return

            async with with_db() as session:
                result = await session.exec(select(func.max(ChatMessage.message_id)))
                max_id = result.one() or 0

            # WATCH retries this callback if another worker increments the counter before EXEC.
            async def raise_floor(pipe):
                current = await pipe.get(MESSAGE_COUNTER)
                if current is not None and int(current) >= max_id:
                    await pipe.unwatch()
                    return
                pipe.multi()
                pipe.set(MESSAGE_COUNTER, max_id)

            await self.redis.transaction(raise_floor, MESSAGE_COUNTER)
            self._counter_ready = True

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
            self._counter_ready = False
            if self._batch_timer:
                self._batch_timer.cancel()
                self._batch_timer = None
            logger.info("Redis message system stopped")


# Global message system instance
redis_message_system = RedisMessageSystem()
