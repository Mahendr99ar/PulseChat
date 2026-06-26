"""
Message persistence logic, isolated from the WebSocket/API layer.

The trickiest correctness problem here: allocating `seq` numbers for a
room when multiple messages can be sent to the *same room* concurrently
(e.g. two different server instances both handling a send for the same
room at the same moment, post-Kafka in Phase 3). A naive "read last_seq,
add 1, write" has a classic read-modify-write race.

Fix: do the increment atomically inside the same SQL statement via
`UPDATE rooms SET last_seq = last_seq + 1 ... RETURNING last_seq`. This
pushes the increment down to a single atomic database operation instead
of a read-then-write race in application code, and works correctly even
with multiple app server processes hitting the same row concurrently
(Postgres serializes the row-level UPDATE).
"""
from __future__ import annotations

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Message, MessageStatus, Room


class DuplicateMessageError(Exception):
    """Raised when a client retries a send with a client_msg_id that was
    already persisted -- the caller should treat this as a successful
    no-op (idempotent retry), not an error to surface to the user."""


class MessageRepository:
    def __init__(self, session: AsyncSession):
        self.session = session

    async def append(
        self,
        room_id: str,
        sender_id: str,
        client_msg_id: str,
        body: str,
    ) -> Message:
        """Atomically allocate the next seq number for this room and
        insert the message. Safe under concurrent calls for the same room
        from multiple coroutines/processes.
        """
        # Step 1: atomically bump and read the room's seq counter.
        result = await self.session.execute(
            update(Room)
            .where(Room.id == room_id)
            .values(last_seq=Room.last_seq + 1)
            .returning(Room.last_seq)
        )
        row = result.first()
        if row is None:
            raise ValueError(f"room {room_id} does not exist")
        next_seq = row[0]

        # Step 2: insert the message at that seq. The unique constraint on
        # (room_id, sender_id, client_msg_id) makes a retried send a no-op
        # at the DB level rather than a duplicate row, even if the seq
        # increment above already happened for this attempt (that's an
        # acceptable, harmless gap in seq numbers -- gaps are fine, only
        # ordering and uniqueness matter).
        stmt = (
            pg_insert(Message)
            .values(
                room_id=room_id,
                sender_id=sender_id,
                client_msg_id=client_msg_id,
                seq=next_seq,
                body=body,
                status=MessageStatus.SENT,
            )
            .on_conflict_do_nothing(constraint="uq_client_msg_id")
            .returning(Message)
        )
        result = await self.session.execute(stmt)
        inserted = result.scalar_one_or_none()
        await self.session.commit()

        if inserted is None:
            # Conflict happened: this exact (room, sender, client_msg_id)
            # was already persisted by an earlier attempt. Fetch and
            # return the original row instead of treating this as a
            # fresh message (idempotent retry semantics).
            existing = await self.session.execute(
                select(Message).where(
                    Message.room_id == room_id,
                    Message.sender_id == sender_id,
                    Message.client_msg_id == client_msg_id,
                )
            )
            msg = existing.scalar_one()
            raise DuplicateMessageError(str(msg.id))

        return inserted

    async def get_page(
        self,
        room_id: str,
        before_seq: int | None = None,
        limit: int = 50,
    ) -> list[Message]:
        """Paginated room history, newest-first, using seq (not
        created_at) as the cursor -- immune to clock-skew ordering bugs.
        """
        query = select(Message).where(Message.room_id == room_id)
        if before_seq is not None:
            query = query.where(Message.seq < before_seq)
        query = query.order_by(Message.seq.desc()).limit(limit)
        result = await self.session.execute(query)
        return list(result.scalars().all())

    async def get_since(self, room_id: str, after_seq: int) -> list[Message]:
        """Used for reconnect replay: 'give me everything I missed since
        the last seq I had before I disconnected.'"""
        query = (
            select(Message)
            .where(Message.room_id == room_id, Message.seq > after_seq)
            .order_by(Message.seq.asc())
        )
        result = await self.session.execute(query)
        return list(result.scalars().all())
