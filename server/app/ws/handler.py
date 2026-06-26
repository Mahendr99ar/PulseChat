"""
The WebSocket connection lifecycle: accept, authenticate, register,
dispatch inbound messages, broadcast outbound ones, and clean up on
disconnect.

Phase 1/2 behavior: fanout is LOCAL ONLY -- a message sent by a user is
delivered directly to other room members connected to this same server
process via the in-memory ConnectionRegistry. Phase 3 swaps the "deliver
to room members" step for "publish to Kafka," and a Kafka consumer task
(running on every instance) becomes the thing that actually pushes to
local sockets. The seam for that swap is the single `_fanout_to_room`
method below -- by Phase 3 this becomes "produce to Kafka" instead of
"call registry directly," and the Kafka consumer calls a sibling function
to do the local delivery. Isolating it here now means Phase 3 doesn't
require restructuring this file.
"""
from __future__ import annotations

import json
import logging

from fastapi import WebSocket, WebSocketDisconnect
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.auth import InvalidTokenError, decode_access_token
from app.core.rate_limiter import TokenBucketRateLimiter
from app.db.models import MessageStatus
from app.db.repository import DuplicateMessageError, MessageRepository
from app.db.session import AsyncSessionLocal
from app.ws.registry import registry
from app.ws.schemas import (
    MessageResponse,
    WSInboundJoinRoom,
    WSInboundLeaveRoom,
    WSInboundPing,
    WSInboundReadReceipt,
    WSInboundSendMessage,
    WSInboundTyping,
    WSMessageType,
    WSOutboundAck,
    WSOutboundError,
    WSOutboundNewMessage,
    WSOutboundPong,
    WSOutboundPresence,
    WSOutboundReadReceipt,
    WSOutboundTypingUpdate,
)

logger = logging.getLogger("chat.ws")

send_rate_limiter = TokenBucketRateLimiter(capacity=20, refill_per_second=1.0)


def _to_message_response(msg) -> MessageResponse:
    return MessageResponse(
        id=msg.id,
        room_id=msg.room_id,
        sender_id=msg.sender_id,
        seq=msg.seq,
        body=msg.body,
        status=msg.status.value if isinstance(msg.status, MessageStatus) else msg.status,
        created_at=msg.created_at,
    )


async def _send_json(ws: WebSocket, payload: dict) -> None:
    try:
        await ws.send_text(json.dumps(payload, default=str))
    except Exception:
        # Socket may already be closing/closed; the disconnect path will
        # clean up the registry entry shortly after. Don't let a failed
        # send to one dead socket take down the broadcast loop.
        logger.debug("failed to send to a websocket, likely already closed", exc_info=True)


async def _fanout_to_room(room_id: str, payload: dict, exclude_user_id: str | None = None) -> None:
    """Deliver `payload` to every user locally connected and subscribed
    to `room_id`. Phase 3 note: this is the exact function that gets
    replaced by 'publish to Kafka topic chat.messages, partitioned by
    room_id' -- every instance's Kafka consumer then calls a local-only
    version of this same fanout for its own connections."""
    for user_id in registry.local_room_members(room_id):
        if user_id == exclude_user_id:
            continue
        for ws in registry.local_sockets_for_user(user_id):
            await _send_json(ws, payload)


async def handle_connection(websocket: WebSocket, token: str) -> None:
    # ── Authenticate before accepting ──────────────────────
    try:
        claims = decode_access_token(token)
    except InvalidTokenError:
        await websocket.close(code=4401, reason="invalid or expired token")
        return

    user_id = claims["sub"]
    await websocket.accept()
    await registry.connect(user_id, websocket)
    await _broadcast_presence(user_id, "online")

    logger.info("user %s connected (instance local conns now %d)", user_id, registry.local_connection_count())

    try:
        while True:
            raw = await websocket.receive_text()
            await _dispatch(websocket, user_id, raw)
    except WebSocketDisconnect:
        pass
    except Exception:
        logger.exception("unexpected error in websocket loop for user %s", user_id)
    finally:
        await registry.disconnect(user_id, websocket)
        if not registry.is_locally_connected(user_id):
            # NOTE (Phase 3 caveat, documented honestly): in a multi-instance
            # deployment this only tells us the user has no connection on
            # THIS instance -- they could still be connected to another
            # instance. True global presence requires a shared store (e.g.
            # Redis) tracking connection counts across instances, which is
            # planned for Phase 3 alongside the Kafka fanout. Marking
            # offline here is correct for single-instance Phase 1/2.
            await _broadcast_presence(user_id, "offline")
        logger.info("user %s disconnected", user_id)


async def _broadcast_presence(user_id: str, status: str) -> None:
    # In Phase 1/2 (single instance) this is sufficient: notify every
    # room this user is a local subscriber of. A real implementation
    # would look up the user's room memberships from the DB; simplified
    # here to "currently subscribed rooms" since that's what a connected
    # client cares about live.
    payload = WSOutboundPresence(user_id=user_id, status=status).model_dump()
    # Best-effort: iterate all rooms this registry currently knows about.
    # (Fine at demo scale; Phase 3 replaces this with a Kafka presence
    # topic so it scales independently of how many rooms exist locally.)
    for room_id in list(registry._room_subscribers.keys()):  # noqa: SLF001 (internal, same module concern)
        if user_id in registry.local_room_members(room_id) or status == "offline":
            await _fanout_to_room(room_id, payload, exclude_user_id=user_id)


async def _dispatch(websocket: WebSocket, user_id: str, raw: str) -> None:
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        await _send_json(websocket, WSOutboundError(code="bad_json", detail="message was not valid JSON").model_dump())
        return

    msg_type = data.get("type")

    try:
        if msg_type == WSMessageType.SEND_MESSAGE.value:
            await _handle_send_message(websocket, user_id, WSInboundSendMessage.model_validate(data))
        elif msg_type == WSMessageType.JOIN_ROOM.value:
            await _handle_join_room(websocket, user_id, WSInboundJoinRoom.model_validate(data))
        elif msg_type == WSMessageType.LEAVE_ROOM.value:
            await _handle_leave_room(user_id, WSInboundLeaveRoom.model_validate(data))
        elif msg_type == WSMessageType.TYPING.value:
            await _handle_typing(user_id, WSInboundTyping.model_validate(data))
        elif msg_type == WSMessageType.READ_RECEIPT.value:
            await _handle_read_receipt(user_id, WSInboundReadReceipt.model_validate(data))
        elif msg_type == WSMessageType.PING.value:
            WSInboundPing.model_validate(data)
            await _send_json(websocket, WSOutboundPong().model_dump())
        else:
            await _send_json(
                websocket,
                WSOutboundError(code="unknown_type", detail=f"unrecognized message type: {msg_type}").model_dump(),
            )
    except ValidationError as e:
        await _send_json(websocket, WSOutboundError(code="validation_error", detail=str(e)).model_dump())


async def _handle_send_message(websocket: WebSocket, user_id: str, msg: WSInboundSendMessage) -> None:
    if not send_rate_limiter.allow(user_id):
        await _send_json(
            websocket,
            WSOutboundError(code="rate_limited", detail="too many messages, slow down").model_dump(),
        )
        return

    async with AsyncSessionLocal() as session:  # type: AsyncSession
        repo = MessageRepository(session)
        try:
            saved = await repo.append(
                room_id=msg.room_id,
                sender_id=user_id,
                client_msg_id=msg.client_msg_id,
                body=msg.body,
            )
        except DuplicateMessageError:
            # Idempotent retry: the original message was already
            # persisted and (presumably) already delivered. Re-ack so the
            # client can stop retrying, but don't re-fanout / re-deliver.
            await _send_json(
                websocket,
                WSOutboundError(code="duplicate_ignored", detail="message already sent").model_dump(),
            )
            return
        except ValueError as e:
            await _send_json(websocket, WSOutboundError(code="room_not_found", detail=str(e)).model_dump())
            return

    response = _to_message_response(saved)

    # Ack to the sender (so their UI can move the message from
    # "sending..." to "sent" state, tagged by their own client_msg_id).
    await _send_json(websocket, WSOutboundAck(client_msg_id=msg.client_msg_id, message=response).model_dump())

    # Fanout to everyone else (locally, in Phase 1/2 -- see module docstring).
    payload = WSOutboundNewMessage(message=response).model_dump()
    await _fanout_to_room(msg.room_id, payload, exclude_user_id=user_id)


async def _handle_join_room(websocket: WebSocket, user_id: str, msg: WSInboundJoinRoom) -> None:
    await registry.subscribe_room(user_id, msg.room_id)

    if msg.resume_from_seq is not None:
        async with AsyncSessionLocal() as session:
            repo = MessageRepository(session)
            missed = await repo.get_since(msg.room_id, msg.resume_from_seq)
        for m in missed:
            await _send_json(websocket, WSOutboundNewMessage(message=_to_message_response(m)).model_dump())


async def _handle_leave_room(user_id: str, msg: WSInboundLeaveRoom) -> None:
    await registry.unsubscribe_room(user_id, msg.room_id)


async def _handle_typing(user_id: str, msg: WSInboundTyping) -> None:
    payload = WSOutboundTypingUpdate(room_id=msg.room_id, user_id=user_id, is_typing=msg.is_typing).model_dump()
    await _fanout_to_room(msg.room_id, payload, exclude_user_id=user_id)


async def _handle_read_receipt(user_id: str, msg: WSInboundReadReceipt) -> None:
    # Persisting last_read_seq omitted here for brevity in this excerpt --
    # see app/db/repository.py RoomMember update in the full read-receipt
    # implementation (Phase 2 task). Broadcasting is shown to illustrate
    # the fanout pattern.
    payload = WSOutboundReadReceipt(room_id=msg.room_id, user_id=user_id, read_seq=msg.read_seq).model_dump()
    await _fanout_to_room(msg.room_id, payload, exclude_user_id=user_id)
