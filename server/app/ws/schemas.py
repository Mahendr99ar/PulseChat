"""
Wire protocol schemas, shared between the WebSocket handler and the
REST API. Using Pydantic for every inbound message means malformed
client input is rejected with a clear validation error before it ever
touches business logic -- important on a WebSocket where a client can
send arbitrary JSON at any time, unlike a REST endpoint where the
framework validates the body once per request.
"""
from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Literal, Optional

from pydantic import BaseModel, Field


# ── REST: auth ──────────────────────────────────────────────
class SignupRequest(BaseModel):
    username: str = Field(min_length=3, max_length=64)
    password: str = Field(min_length=8, max_length=128)


class LoginRequest(BaseModel):
    username: str
    password: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: Literal["bearer"] = "bearer"
    user_id: str
    username: str


# ── REST: rooms / history ───────────────────────────────────
class CreateRoomRequest(BaseModel):
    name: str = Field(min_length=1, max_length=128)
    member_user_ids: list[str] = Field(default_factory=list)
    is_direct_message: bool = False


class RoomResponse(BaseModel):
    id: str
    name: str
    is_direct_message: bool
    last_seq: int


class MessageResponse(BaseModel):
    id: str
    room_id: str
    sender_id: str
    seq: int
    body: str
    status: str
    created_at: datetime


# ── WebSocket: client -> server ─────────────────────────────
class WSMessageType(str, Enum):
    SEND_MESSAGE = "send_message"
    JOIN_ROOM = "join_room"
    LEAVE_ROOM = "leave_room"
    TYPING = "typing"
    READ_RECEIPT = "read_receipt"
    PING = "ping"


class WSInboundSendMessage(BaseModel):
    type: Literal[WSMessageType.SEND_MESSAGE] = WSMessageType.SEND_MESSAGE
    room_id: str
    client_msg_id: str  # client-generated UUID, for idempotent retry
    body: str = Field(min_length=1, max_length=4096)


class WSInboundJoinRoom(BaseModel):
    type: Literal[WSMessageType.JOIN_ROOM] = WSMessageType.JOIN_ROOM
    room_id: str
    # resume_from_seq lets a reconnecting client say "I last saw seq=42,
    # send me everything after that" instead of re-fetching full history.
    resume_from_seq: Optional[int] = None


class WSInboundLeaveRoom(BaseModel):
    type: Literal[WSMessageType.LEAVE_ROOM] = WSMessageType.LEAVE_ROOM
    room_id: str


class WSInboundTyping(BaseModel):
    type: Literal[WSMessageType.TYPING] = WSMessageType.TYPING
    room_id: str
    is_typing: bool


class WSInboundReadReceipt(BaseModel):
    type: Literal[WSMessageType.READ_RECEIPT] = WSMessageType.READ_RECEIPT
    room_id: str
    read_seq: int


class WSInboundPing(BaseModel):
    type: Literal[WSMessageType.PING] = WSMessageType.PING


# ── WebSocket: server -> client ─────────────────────────────
class WSOutboundType(str, Enum):
    NEW_MESSAGE = "new_message"
    MESSAGE_ACK = "message_ack"          # confirms a send_message was persisted
    PRESENCE_UPDATE = "presence_update"
    TYPING_UPDATE = "typing_update"
    READ_RECEIPT_UPDATE = "read_receipt_update"
    ROOM_HISTORY = "room_history"        # replay on join/reconnect
    ERROR = "error"
    PONG = "pong"


class WSOutboundNewMessage(BaseModel):
    type: Literal[WSOutboundType.NEW_MESSAGE] = WSOutboundType.NEW_MESSAGE
    message: MessageResponse


class WSOutboundAck(BaseModel):
    type: Literal[WSOutboundType.MESSAGE_ACK] = WSOutboundType.MESSAGE_ACK
    client_msg_id: str
    message: MessageResponse


class WSOutboundPresence(BaseModel):
    type: Literal[WSOutboundType.PRESENCE_UPDATE] = WSOutboundType.PRESENCE_UPDATE
    user_id: str
    status: Literal["online", "offline"]


class WSOutboundTypingUpdate(BaseModel):
    type: Literal[WSOutboundType.TYPING_UPDATE] = WSOutboundType.TYPING_UPDATE
    room_id: str
    user_id: str
    is_typing: bool


class WSOutboundReadReceipt(BaseModel):
    type: Literal[WSOutboundType.READ_RECEIPT_UPDATE] = WSOutboundType.READ_RECEIPT_UPDATE
    room_id: str
    user_id: str
    read_seq: int


class WSOutboundError(BaseModel):
    type: Literal[WSOutboundType.ERROR] = WSOutboundType.ERROR
    code: str
    detail: str


class WSOutboundPong(BaseModel):
    type: Literal[WSOutboundType.PONG] = WSOutboundType.PONG
