from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_current_user_id
from app.db.models import Room, RoomMember
from app.db.repository import MessageRepository
from app.db.session import get_db
from app.ws.handler import _to_message_response
from app.ws.schemas import CreateRoomRequest, MessageResponse, RoomResponse

router = APIRouter(prefix="/rooms", tags=["rooms"])


@router.post("", response_model=RoomResponse, status_code=201)
async def create_room(
    body: CreateRoomRequest,
    user_id: str = Depends(get_current_user_id),
    db: AsyncSession = Depends(get_db),
):
    room = Room(name=body.name, is_direct_message=body.is_direct_message)
    db.add(room)
    await db.flush()  # assigns room.id without committing yet

    member_ids = set(body.member_user_ids) | {user_id}
    for uid in member_ids:
        db.add(RoomMember(room_id=room.id, user_id=uid))

    await db.commit()
    await db.refresh(room)
    return RoomResponse(id=room.id, name=room.name, is_direct_message=room.is_direct_message, last_seq=room.last_seq)


@router.get("/{room_id}/messages", response_model=list[MessageResponse])
async def get_room_history(
    room_id: str,
    before_seq: int | None = Query(default=None),
    limit: int = Query(default=50, le=200),
    user_id: str = Depends(get_current_user_id),
    db: AsyncSession = Depends(get_db),
):
    # Authorization check: only room members can read history.
    member = await db.execute(
        select(RoomMember).where(RoomMember.room_id == room_id, RoomMember.user_id == user_id)
    )
    if member.scalar_one_or_none() is None:
        raise HTTPException(status_code=403, detail="not a member of this room")

    repo = MessageRepository(db)
    messages = await repo.get_page(room_id, before_seq=before_seq, limit=limit)
    return [_to_message_response(m) for m in messages]
