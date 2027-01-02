import asyncio
from datetime import datetime
from functools import partialmethod
import json
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock, patch

from fastapi import WebSocket, WebSocketDisconnect
from pydantic_settings import BaseSettings
from sqlalchemy import create_engine
from sqlmodel import Session, SQLModel, col, select
from sqlmodel.ext.asyncio.session import AsyncSession

with patch.object(BaseSettings, "__init__", partialmethod(BaseSettings.__init__, _env_file=None)):
    from app.database import ChatChannel, ChatChannelModel, ChatMessageModel, TeamRequest, User, UserModel
    from app.database.chat import ChannelType, ChatMessage, ChatMessageCounter
    from app.database.notification import insert_notification
    from app.models.notification import TeamApplicationStore
    from app.router.notification.banchobot import bot
    from app.router.notification.message import PMReq, create_new_pm
    from app.router.notification.server import ChatServer, _listen_stop, chat_websocket
    from app.service.redis_message_system import MESSAGE_COUNTER, RedisMessageSystem


class TestNotificationRuntime(IsolatedAsyncioTestCase):
    async def test_notification_reads_receiver_before_commit_expires_request(self):
        request = Mock(spec=TeamRequest, team_id=5, user_id=7)
        request.team = Mock(flag_url=None, leader_id=9)
        request.user = Mock(username="applicant")
        detail = TeamApplicationStore.init(request)
        session = AsyncMock(spec=AsyncSession)
        rows = []
        session.add.side_effect = rows.append

        def flush():
            rows[0].id = 12

        def expire():
            del request.team

        session.flush.side_effect = flush
        session.commit.side_effect = expire
        assert await insert_notification(session, detail) == 12
        assert rows[0].details == {"title": "applicant", "cover_url": ""}
        assert rows[1].notification_id == 12
        assert rows[1].user_id == 9
        session.commit.assert_awaited_once()

    async def test_bot_commands_for_new_user(self):
        session = AsyncMock()
        session.exec.return_value = Mock(first=Mock(return_value=None))
        user = User(id=7, username="new")
        channel = ChatChannel(channel_id=1, channel_name="chat", type=ChannelType.PUBLIC, description="")
        with patch.object(bot, "send_reply") as send_reply:
            await bot.try_handle(user, channel, "!stats", session)
            send_reply.assert_awaited_with(user, "User 'new' has no statistics.", session, src_channel=channel)
            await bot.try_handle(user, channel, "!roll 0", session)
            send_reply.assert_awaited_with(user, "Usage: !roll [positive maximum]", session, src_channel=channel)
            await bot.try_handle(user, channel, "!roll 1", session)
            send_reply.assert_awaited_with(user, "new rolls 1 point(s)", session, src_channel=channel)

    async def test_pm_title_when_other_user_is_missing(self):
        server = ChatServer()
        server.channels[5] = [7, 9]
        channel = ChatChannel(channel_id=5, channel_name="pm_7_9", type=ChannelType.PM, description="")
        user = User(id=7, username="sender")
        session = AsyncMock()
        session.exec.return_value = Mock(one_or_none=Mock(side_effect=["recipient", None]))
        assert await ChatChannelModel.name(session, channel, user, server) == "recipient"
        assert await ChatChannelModel.name(session, channel, user, server) == "pm_7_9"

    async def test_disconnection_cleans_channels_and_preserves_replacement(self):
        server = ChatServer()
        old_socket = AsyncMock(spec=WebSocket)
        old_socket.receive_json.side_effect = WebSocketDisconnect(1000)
        new_socket = AsyncMock(spec=WebSocket)
        new_socket.receive_json.side_effect = WebSocketDisconnect(1000)
        server.connect(7, old_socket)
        server.connect(7, new_socket)
        server.channels = {1: [7, 9], 2: [7]}
        with patch("app.router.notification.server.server", server):
            await _listen_stop(old_socket, 7)
            assert server.connect_client[7] is new_socket
            assert server.channels == {1: [7, 9], 2: [7]}
            await _listen_stop(new_socket, 7)
            assert 7 not in server.connect_client
            assert server.channels == {1: [9]}

    async def test_socket_closed_during_send_does_not_abort_notification_delivery(self):
        server = ChatServer()
        send = AsyncMock(side_effect=[None, OSError()])
        socket = WebSocket({"type": "websocket"}, AsyncMock(return_value={"type": "websocket.connect"}), send)
        await socket.accept()
        server.connect(7, socket)
        await server.send_event(7, {"event": "new", "data": None})
        assert 7 not in server.connect_client
        await server.send_event(7, {"event": "new", "data": None})
        assert send.await_count == 2

    async def test_disconnected_socket_cannot_join_more_channels_during_login(self):
        server = ChatServer()
        server._subscribed = True
        public = ChatChannel(channel_id=1, channel_name="chat", type=ChannelType.PUBLIC, description="")
        room = ChatChannel(channel_id=2, channel_name="mp_2", type=ChannelType.MULTIPLAYER, description="")
        session = AsyncMock()
        session.exec.side_effect = [Mock(first=lambda: public), Mock(all=lambda: [room])]

        async def factory():
            yield session

        receive = AsyncMock(
            side_effect=[
                {"type": "websocket.connect"},
                {"type": "websocket.receive", "text": '{"event":"chat.start"}'},
                {"type": "websocket.disconnect", "code": 1000},
            ]
        )
        socket = WebSocket({"type": "websocket"}, receive, AsyncMock(side_effect=[None, OSError()]))
        with (
            patch("app.router.notification.server.server", server),
            patch("app.router.notification.server._validate_token", return_value=(User(id=7), Mock(id=10))),
            patch("app.router.notification.server.LoginSessionService.get_state", return_value=Mock()),
            patch.object(ChatChannelModel, "transform", return_value={"channel_id": 1}),
        ):
            await chat_websocket(socket, factory, token=None, access_token=None, authorization="Bearer test")
        assert not server.connect_client
        assert not server.channels

    async def test_replaying_rounded_mysql_timestamp_does_not_create_a_second_message(self):
        system = RedisMessageSystem()
        system.redis = AsyncMock()
        system.redis.get.return_value = json.dumps(
            {
                "channel_id": 5,
                "sender_id": 7,
                "content": "test",
                "timestamp": "2027-01-02T16:44:05.750",
                "type": "plain",
            }
        )
        session = AsyncMock(spec=AsyncSession)
        session.get.return_value = ChatMessage(
            message_id=27, channel_id=5, sender_id=7, content="test", timestamp=datetime(2027, 1, 2, 16, 44, 6)
        )
        with (
            patch("app.service.redis_message_system.with_db") as db,
            patch.object(system, "save_message", return_value=28) as save,
        ):
            db.return_value.__aenter__.return_value = session
            await system._process_message_batch(["5:27"])
        save.assert_not_awaited()
        session.add.assert_not_called()

    async def test_legacy_worker_reserves_a_distinct_id_before_sql_flush(self):
        await self.check_legacy_reservation(auto_id=26, expected_id=26)
        await self.check_legacy_reservation(auto_id=27, expected_id=28)

    async def check_legacy_reservation(self, auto_id: int, expected_id: int):
        system = RedisMessageSystem()
        system.redis = AsyncMock()
        session = AsyncMock(spec=AsyncSession)
        counter = ChatMessageCounter(id=1, last_id=25)
        session.exec.side_effect = [Mock(one=lambda: counter), Mock(one=lambda: 25)]
        current = 25
        payloads = {}

        def sync(_script, _num_keys, _key, floor, reserve=0, claim=None):
            nonlocal current
            if claim and current >= floor:
                return 0
            current = max(current, floor) + reserve
            return current

        def flush():
            nonlocal current
            message = session.add.call_args.args[0]
            if message.message_id is None:
                current += 1  # Legacy INCR before the new worker commits.
                payloads[f"msg:5:{current}"] = "pending"
                message.message_id = auto_id

        def store(key, value, *, nx=False, **_kwargs):
            if nx and key in payloads:
                return None
            payloads[key] = value
            return True

        session.flush.side_effect = flush
        system.redis.eval.side_effect = sync
        system.redis.set.side_effect = store
        system.redis.type.return_value = "none"
        with (
            patch("app.service.redis_message_system.with_db") as db,
            patch.object(UserModel, "transform", return_value={"id": 7}),
        ):
            db.return_value.__aenter__.return_value = session
            response = await system.send_message(5, User(id=7), "new")
        assert response["message_id"] == expected_id
        assert payloads.get("msg:5:27") == "pending"
        assert json.loads(payloads[f"msg:5:{expected_id}"])["content"] == "new"
        if auto_id == 27:
            session.begin_nested.return_value.__aenter__.return_value.rollback.assert_awaited_once()
        # An earlier reservation may survive a lost Redis counter.
        await system._store_to_redis(27, 5, response)
        assert payloads["msg:5:27"] == "pending"

    async def test_counter_recovers_unpersisted_reservations_across_workers(self):
        engine = create_engine("sqlite://")
        self.addCleanup(engine.dispose)
        tables = SQLModel.metadata.tables
        names = ("lazer_users", "chat_channels", "chat_messages", "chat_message_counter")
        SQLModel.metadata.create_all(engine, tables=[tables[name] for name in names])
        with Session(engine) as db:
            db.add(ChatMessage(message_id=25, channel_id=5, sender_id=7, content="existing"))
            db.add(ChatMessageCounter(id=1, last_id=20))
            db.commit()
            session = AsyncMock()
            session.exec.side_effect = db.exec
            session.add = db.add
            session.flush.side_effect = db.flush
            session.commit.side_effect = db.commit
            session.begin_nested = Mock(return_value=AsyncMock())
            first, second = RedisMessageSystem(), RedisMessageSystem()
            first.redis = second.redis = AsyncMock()
            current = 30

            def sync(_script, _num_keys, key, floor, reserve, claim=None):
                nonlocal current
                assert key == MESSAGE_COUNTER
                if claim and current >= floor:
                    return 0
                current = max(current, floor) + reserve
                return current

            first.redis.eval.side_effect = sync
            with patch("app.service.redis_message_system.with_db") as with_db:
                with_db.return_value.__aenter__.return_value = session
                await first._warm_message_counter()
                assert current == 30
                assert await first.save_message(session, ChatMessage(channel_id=5, sender_id=7, content="first")) == 31
                current = 0
                # Realtime uses an auto-generated ID immediately after the Python message.
                other = ChatMessage(channel_id=5, sender_id=7, content="realtime")
                db.add(other)
                db.commit()
                assert other.message_id == 32
                assert await second.save_message(session, ChatMessage(channel_id=7, sender_id=7, content="next")) == 33
                assert db.exec(select(ChatMessageCounter)).one().last_id == 33
                assert current == 33
                assert db.exec(select(ChatMessage.content).order_by(col(ChatMessage.message_id))).all() == [
                    "existing",
                    "first",
                    "realtime",
                    "next",
                ]

    async def test_counter_does_not_publish_an_uncommitted_id(self):
        system = RedisMessageSystem()
        system.redis = AsyncMock()
        system.redis.eval.return_value = 26
        session = AsyncMock(spec=AsyncSession)
        counter = ChatMessageCounter(id=1, last_id=25)
        session.exec.side_effect = [Mock(one=Mock(return_value=counter)), Mock(one=Mock(return_value=25))]
        session.commit.side_effect = ConnectionError("unavailable")
        msg = ChatMessage(channel_id=5, sender_id=7, content="test")
        session.flush.side_effect = lambda: setattr(msg, "message_id", 26)
        results = await asyncio.gather(system.save_message(session, msg), return_exceptions=True)
        assert isinstance(results[0], ConnectionError)
        system.redis.set.assert_not_awaited()

    async def test_bot_and_pm_share_storage_with_channel_messages(self):
        channel = ChatChannel(channel_id=5, channel_name="pm_7_9", type=ChannelType.PM, description="")
        session = AsyncMock(spec=AsyncSession)
        session.get.return_value = AsyncMock(is_restricted=AsyncMock(return_value=False))
        session.get.return_value.is_user_can_pm.return_value = (True, "")
        user = User(id=7, username="sender")
        system = RedisMessageSystem()
        system.redis = AsyncMock()
        system.redis.eval.side_effect = lambda _script, _n, _key, floor, reserve: floor + reserve
        system.redis.type.return_value = "none"
        counter = ChatMessageCounter(id=1, last_id=0)
        values = (counter, 0, counter, 1, counter, 2)
        session.exec.side_effect = [Mock(one=Mock(return_value=value)) for value in values]

        def flush():
            session.add.call_args.args[0].message_id = session.add.call_count

        session.flush.side_effect = flush
        with (
            patch("app.service.redis_message_system.with_db") as db,
            patch("app.router.notification.banchobot.redis_message_system", system),
            patch("app.router.notification.message.redis_message_system", system),
            patch("app.router.notification.server.server.send_message_to_channel"),
            patch("app.router.notification.server.server.batch_join_channel"),
            patch.object(User, "is_restricted", return_value=False),
            patch.object(ChatChannel, "get_pm_channel", return_value=channel),
            patch.object(ChatChannelModel, "transform", return_value={"channel_id": 5}),
            patch.object(ChatMessageModel, "transform", side_effect=lambda msg, **_kwargs: msg.model_dump()),
            patch.object(UserModel, "transform", return_value={"id": 7}),
        ):
            db.return_value.__aenter__.return_value = session
            response = await system.send_message(5, user, "player")
            assert response["message_id"] == 1
            system.redis.lpush.assert_not_awaited()
            await bot.send_message(channel, "bot", session)
            await create_new_pm(session, PMReq(target_id=9, message="pm"), user, AsyncMock())
            assert [call.args[0].message_id for call in session.add.call_args_list] == [1, 2, 3]

    async def test_full_redis_page_includes_newer_database_reply(self):
        system = RedisMessageSystem()
        cached = {
            "message_id": 1,
            "channel_id": 5,
            "content": "player",
            "sender_id": 7,
            "timestamp": "2027-01-01T00:00:00",
            "type": "plain",
        }
        reply = {**cached, "message_id": 2, "content": "bot"}
        with (
            patch("app.service.redis_message_system.with_db") as db,
            patch.object(UserModel, "transform", return_value={"id": 7}),
            patch.object(system, "_get_from_redis", return_value=[cached]),
            patch.object(system, "_get_from_database_only", return_value=[reply]),
        ):
            db.return_value.__aenter__.return_value.get.return_value = User(id=7, username="sender")
            assert await system.get_messages(5, limit=1) == [reply]
            history = await system.get_messages(5, limit=2)
            assert [item["message_id"] for item in history] == [1, 2]
