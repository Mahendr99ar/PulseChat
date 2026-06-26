"""
ORM models.

Schema design notes (worth being able to explain in an interview):

- `messages.room_id` + `messages.seq` together give a per-room monotonic
  ordering that's independent of wall-clock time (clock skew across
  servers can make `created_at` ordering ambiguous when two messages land
  within the same millisecond on different instances; `seq` cannot).
- `messages.client_msg_id` lets clients safely retry a send (e.g. after a
  WebSocket reconnect where the ack was lost) without creating a
  duplicate message — enforced with a unique constraint per (room_id,
  sender_id, client_msg_id).
- `room_members` is a many-to-many join table rather than an array column,
  so we can index membership lookups and add per-membership metadata
  (e.g. last_read_seq for unread counts / read receipts) without
  rewriting the schema later.
"""
from __future__ import annotations

import enum
import uuid
from datetime import datetime

from sqlalchemy import (
    BigInteger,
    DateTime,
    Enum,
    ForeignKey,
    Index,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.session import Base


def _uuid() -> str:
    return str(uuid.uuid4())


class User(Base):
    __tablename__ = "users"

    id: Mapped[str] = mapped_column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    username: Mapped[str] = mapped_column(String(64), unique=True, index=True, nullable=False)
    password_hash: Mapped[str] = mapped_column(String(255), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    memberships: Mapped[list["RoomMember"]] = relationship(back_populates="user")


class Room(Base):
    __tablename__ = "rooms"

    id: Mapped[str] = mapped_column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    name: Mapped[str] = mapped_column(String(128), nullable=False)
    is_direct_message: Mapped[bool] = mapped_column(default=False)  # 1:1 vs group room
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    # Monotonically increasing per-room counter, source of truth for
    # message ordering. Incremented transactionally when a message is
    # inserted (see MessageRepository.append).
    last_seq: Mapped[int] = mapped_column(BigInteger, default=0, nullable=False)

    members: Mapped[list["RoomMember"]] = relationship(back_populates="room")
    messages: Mapped[list["Message"]] = relationship(back_populates="room")


class RoomMember(Base):
    __tablename__ = "room_members"
    __table_args__ = (UniqueConstraint("room_id", "user_id", name="uq_room_user"),)

    id: Mapped[str] = mapped_column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    room_id: Mapped[str] = mapped_column(ForeignKey("rooms.id", ondelete="CASCADE"), index=True)
    user_id: Mapped[str] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"), index=True)
    joined_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    # Read-receipt tracking: highest message seq this user has read in
    # this room. Lets us compute unread counts as `room.last_seq - last_read_seq`
    # in O(1) instead of scanning messages.
    last_read_seq: Mapped[int] = mapped_column(BigInteger, default=0, nullable=False)

    room: Mapped["Room"] = relationship(back_populates="members")
    user: Mapped["User"] = relationship(back_populates="memberships")


class MessageStatus(str, enum.Enum):
    SENT = "sent"
    DELIVERED = "delivered"
    READ = "read"


class Message(Base):
    __tablename__ = "messages"
    __table_args__ = (
        UniqueConstraint("room_id", "sender_id", "client_msg_id", name="uq_client_msg_id"),
        # Composite index for the hot-path query: "give me messages in
        # this room, ordered by seq, paginated" — this is the single most
        # frequent query in the system (every room load / scroll-up).
        Index("ix_messages_room_seq", "room_id", "seq"),
    )

    id: Mapped[str] = mapped_column(UUID(as_uuid=False), primary_key=True, default=_uuid)
    room_id: Mapped[str] = mapped_column(ForeignKey("rooms.id", ondelete="CASCADE"), index=True)
    sender_id: Mapped[str] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"), index=True)

    # Client-generated idempotency key (e.g. a UUID generated on the
    # client when the user hits "send"). Lets the client safely retry
    # a send after a dropped ack without the server creating a duplicate.
    client_msg_id: Mapped[str] = mapped_column(String(64), nullable=False)

    seq: Mapped[int] = mapped_column(BigInteger, nullable=False)  # per-room monotonic order
    body: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[MessageStatus] = mapped_column(
        Enum(MessageStatus, native_enum=False), default=MessageStatus.SENT
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    room: Mapped["Room"] = relationship(back_populates="messages")
