"""Notification router module.

This module provides endpoints for managing user notifications,
including fetching unread notifications and marking them as read.
"""

from datetime import UTC, datetime
from typing import Any

from app.config import settings
from app.database.notification import Notification, UserNotification
from app.database.user import User
from app.dependencies.database import Database
from app.dependencies.user import ClientUser
from app.helpers import utcnow
from app.models.chat import ChatEvent
from app.router.v2 import api_v2_router as router

from . import channel, message  # noqa: F401
from .server import (
    chat_router as chat_router,
    server,
)

from fastapi import Body, Query
from pydantic import BaseModel, field_serializer
from sqlmodel import col, func, select

__all__ = ["chat_router"]


class NotificationItem(BaseModel):
    """A notification as seen by the consumer.

    Attributes:
        is_read: Read state of this user's copy of the notification.
    """

    id: int
    name: str
    category: str
    created_at: datetime
    object_type: str
    object_id: int
    source_user_id: int
    details: dict[str, Any]
    is_read: bool

    @classmethod
    def from_db(cls, user_notification: UserNotification) -> "NotificationItem":
        """Build the response item from a user notification row.

        Args:
            user_notification: The row linking a notification to its receiver.

        Returns:
            The serialisable notification item.
        """
        notification = user_notification.notification
        return cls(
            id=notification.id,
            # StrEnum 的 str() 就是枚举值；数据库里若存在历史遗留的普通字符串也不至于抛错。
            name=str(notification.name),
            category=notification.category,
            created_at=notification.created_at,
            object_type=notification.object_type,
            object_id=notification.object_id,
            source_user_id=notification.source_user_id,
            details=notification.details,
            is_read=user_notification.is_read,
        )

    @field_serializer("created_at")
    def serialize_created_at(self, value: datetime) -> str:
        """Emit an aware timestamp so browsers do not read it as local time.

        Args:
            value: Naive UTC datetime read back from the database.

        Returns:
            ISO 8601 timestamp with a UTC offset.
        """
        return (value if value.tzinfo is not None else value.replace(tzinfo=UTC)).isoformat()


class NotificationResp(BaseModel):
    """Response model for notification listing.

    Attributes:
        has_more: Whether there are more notifications to fetch.
        notifications: Notifications of the current user, newest first.
        unread_count: Total count of unread notifications.
        notification_endpoint: WebSocket endpoint URL for real-time notifications.
    """

    has_more: bool
    notifications: list[NotificationItem]
    unread_count: int
    notification_endpoint: str


@router.get(
    "/notifications",
    tags=["Notification", "Chat"],
    name="Get Notifications",
    description=(
        "Get unread notifications for the current user, sorted by ID. Also returns the notification server endpoint."
    ),
    response_model=NotificationResp,
)
async def get_notifications(
    session: Database,
    current_user: ClientUser,
    max_id: int | None = Query(None, description="Get notifications with ID less than this value"),
):
    """Get unread notifications for the current user.

    Args:
        session: Database session.
        max_id: Optional maximum notification ID for pagination.
        current_user: The authenticated user.

    Returns:
        NotificationResp containing unread notifications and metadata.
    """
    if settings.server_url is not None:
        notification_endpoint = f"{settings.server_url}notification-server".replace("http://", "ws://").replace(
            "https://", "wss://"
        )
    else:
        notification_endpoint = "/notification-server"
    query = select(UserNotification).where(
        UserNotification.user_id == current_user.id,
        col(UserNotification.is_read).is_(False),
    )
    if max_id is not None:
        query = query.where(UserNotification.notification_id < max_id)
    page_size = 50
    notifications = (
        await session.exec(query.order_by(col(UserNotification.notification_id).desc()).limit(page_size + 1))
    ).all()
    total_count = (
        await session.exec(
            select(func.count())
            .select_from(UserNotification)
            .where(
                UserNotification.user_id == current_user.id,
                col(UserNotification.is_read).is_(False),
            )
        )
    ).one()
    return NotificationResp(
        has_more=len(notifications) > page_size,
        notifications=[NotificationItem.from_db(notification) for notification in notifications[:page_size]],
        unread_count=total_count,
        notification_endpoint=notification_endpoint,
    )


class _IdentityReq(BaseModel):
    """Request model for identifying notifications.

    Attributes:
        category: Notification category filter.
        id: Specific notification ID.
        object_id: Related object ID.
        object_type: Related object type.
    """

    category: str | None = None
    id: int | None = None
    object_id: int | None = None
    object_type: str | None = None


async def _get_notifications(
    session: Database, current_user: User, identities: list[_IdentityReq]
) -> list[UserNotification]:
    """Fetch notifications matching the given identity filters.

    Args:
        session: Database session.
        current_user: The authenticated user.
        identities: List of identity filters to match notifications.

    Returns:
        List of matching UserNotification objects.
    """
    result: dict[int, UserNotification] = {}
    base_query = select(UserNotification).where(
        UserNotification.user_id == current_user.id,
        col(UserNotification.is_read).is_(False),
    )
    for identity in identities:
        # Each filter must narrow the previous one; rebuilding from ``base_query``
        # discarded all but the last condition, so an identity carrying both
        # object_id and object_type matched far more notifications than intended.
        query = base_query
        if identity.id is not None:
            query = query.where(UserNotification.notification_id == identity.id)
        if identity.object_id is not None:
            query = query.where(
                col(UserNotification.notification).has(col(Notification.object_id) == identity.object_id)
            )
        if identity.object_type is not None:
            query = query.where(
                col(UserNotification.notification).has(col(Notification.object_type) == identity.object_type)
            )
        if identity.category is not None:
            query = query.where(col(UserNotification.notification).has(col(Notification.category) == identity.category))
        # An identity without any condition would match every unread notification
        # and silently mark the whole inbox as read.
        if query is base_query:
            continue
        result.update({n.notification_id: n for n in await session.exec(query)})
    return list(result.values())


@router.post(
    "/notifications/mark-read",
    tags=["Notification", "Chat"],
    name="Mark Notifications as Read",
    description="Mark the current user's notifications as read.",
    status_code=204,
)
async def mark_notifications_as_read(
    session: Database,
    current_user: ClientUser,
    identities: list[_IdentityReq] = Body(default_factory=list),
    notifications: list[_IdentityReq] = Body(default_factory=list),
):
    """Mark specified notifications as read.

    Args:
        session: Database session.
        identities: List of notification identity filters.
        notifications: Additional notification identity filters.
        current_user: The authenticated user.
    """
    identities.extend(notifications)
    user_notifications = await _get_notifications(session, current_user, identities)
    for user_notification in user_notifications:
        user_notification.is_read = True

    await server.send_event(
        current_user.id,
        ChatEvent(
            event="read",
            data={
                "notifications": [i.model_dump() for i in identities],
                "read_count": len(user_notifications),
                "timestamp": utcnow().isoformat(),
            },
        ),
    )
    await session.commit()
