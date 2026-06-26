"""
Pytest suite for the DB + repository + auth + rate-limiter layers, run
against an in-memory SQLite DB so it needs no Docker/Postgres to execute
(fast local + CI feedback loop). See README.md "Testing" section for how
this complements (not replaces) testing against real Postgres.

Run with:
    cd tests
    pytest test_chat_system.py -v
"""
from __future__ import annotations

import asyncio
import os
import sys
import uuid

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "server"))

from app.core.auth import create_access_token, decode_access_token, hash_password, verify_password
from app.core.rate_limiter import TokenBucketRateLimiter
from app.db.models import Base, Room, RoomMember, User
from app.db.repository import DuplicateMessageError, MessageRepository


@pytest_asyncio.fixture
async def session_factory():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(bind=engine, expire_on_commit=False)
    yield factory
    await engine.dispose()


@pytest_asyncio.fixture
async def room_and_users(session_factory):
    async with session_factory() as session:
        alice = User(id=str(uuid.uuid4()), username="alice", password_hash=hash_password("pw"))
        bob = User(id=str(uuid.uuid4()), username="bob", password_hash=hash_password("pw"))
        session.add_all([alice, bob])
        await session.flush()

        room = Room(id=str(uuid.uuid4()), name="general")
        session.add(room)
        await session.flush()
        session.add(RoomMember(id=str(uuid.uuid4()), room_id=room.id, user_id=alice.id))
        session.add(RoomMember(id=str(uuid.uuid4()), room_id=room.id, user_id=bob.id))
        await session.commit()

        return {"alice": alice.id, "bob": bob.id, "room": room.id}


# ── Auth ─────────────────────────────────────────────────────

def test_password_hash_roundtrip():
    h = hash_password("correct horse battery staple")
    assert verify_password("correct horse battery staple", h)
    assert not verify_password("wrong password", h)


def test_jwt_roundtrip():
    token = create_access_token(user_id="user-123", username="alice")
    claims = decode_access_token(token)
    assert claims["sub"] == "user-123"
    assert claims["username"] == "alice"


def test_jwt_rejects_tampered_token():
    from app.core.auth import InvalidTokenError
    token = create_access_token(user_id="user-123", username="alice")
    tampered = token[:-4] + "abcd"
    with pytest.raises(InvalidTokenError):
        decode_access_token(tampered)


# ── Message ordering / persistence ──────────────────────────

@pytest.mark.asyncio
async def test_messages_get_strictly_increasing_seq(session_factory, room_and_users):
    async with session_factory() as session:
        repo = MessageRepository(session)
        m1 = await repo.append(room_and_users["room"], room_and_users["alice"], str(uuid.uuid4()), "hi")
        m2 = await repo.append(room_and_users["room"], room_and_users["bob"], str(uuid.uuid4()), "hello")
        m3 = await repo.append(room_and_users["room"], room_and_users["alice"], str(uuid.uuid4()), "how are you")
        assert (m1.seq, m2.seq, m3.seq) == (1, 2, 3)


@pytest.mark.asyncio
async def test_duplicate_client_msg_id_is_idempotent(session_factory, room_and_users):
    async with session_factory() as session:
        repo = MessageRepository(session)
        client_id = str(uuid.uuid4())
        await repo.append(room_and_users["room"], room_and_users["alice"], client_id, "msg")
        with pytest.raises(DuplicateMessageError):
            await repo.append(room_and_users["room"], room_and_users["alice"], client_id, "msg")


@pytest.mark.asyncio
async def test_pagination_newest_first(session_factory, room_and_users):
    async with session_factory() as session:
        repo = MessageRepository(session)
        for i in range(5):
            await repo.append(room_and_users["room"], room_and_users["alice"], str(uuid.uuid4()), f"msg {i}")
        page = await repo.get_page(room_and_users["room"], limit=2)
        assert len(page) == 2
        assert page[0].seq > page[1].seq


@pytest.mark.asyncio
async def test_get_since_returns_ascending_replay(session_factory, room_and_users):
    async with session_factory() as session:
        repo = MessageRepository(session)
        for i in range(5):
            await repo.append(room_and_users["room"], room_and_users["alice"], str(uuid.uuid4()), f"msg {i}")
        missed = await repo.get_since(room_and_users["room"], after_seq=2)
        assert [m.seq for m in missed] == [3, 4, 5]


@pytest.mark.asyncio
async def test_concurrent_sends_produce_unique_seq(session_factory, room_and_users):
    async def send_one(i):
        async with session_factory() as session:
            repo = MessageRepository(session)
            return await repo.append(
                room_and_users["room"], room_and_users["alice"], str(uuid.uuid4()), f"concurrent {i}"
            )

    results = await asyncio.gather(*[send_one(i) for i in range(25)])
    seqs = [m.seq for m in results]
    assert len(seqs) == len(set(seqs)), "seq numbers must never collide under concurrency"


@pytest.mark.asyncio
async def test_append_to_nonexistent_room_raises(session_factory, room_and_users):
    async with session_factory() as session:
        repo = MessageRepository(session)
        with pytest.raises(ValueError):
            await repo.append("nonexistent-room-id", room_and_users["alice"], str(uuid.uuid4()), "msg")


# ── Rate limiter ─────────────────────────────────────────────

def test_rate_limiter_enforces_capacity():
    limiter = TokenBucketRateLimiter(capacity=3, refill_per_second=0.001)  # effectively no refill in test window
    key = "user-x"
    assert limiter.allow(key) is True
    assert limiter.allow(key) is True
    assert limiter.allow(key) is True
    assert limiter.allow(key) is False


@pytest.mark.asyncio
async def test_rate_limiter_refills_over_time():
    limiter = TokenBucketRateLimiter(capacity=1, refill_per_second=1000)
    key = "user-y"
    assert limiter.allow(key) is True
    assert limiter.allow(key) is False
    await asyncio.sleep(0.01)
    assert limiter.allow(key) is True


def test_rate_limiter_keys_are_independent():
    limiter = TokenBucketRateLimiter(capacity=1, refill_per_second=0.001)
    assert limiter.allow("user-a") is True
    assert limiter.allow("user-b") is True  # different key, independent bucket
    assert limiter.allow("user-a") is False  # user-a's own bucket is now empty
