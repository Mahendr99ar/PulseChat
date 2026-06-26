"""
Integration test for the DB + repository layer, run against an in-memory
SQLite database instead of Postgres. This lets us verify core correctness
(seq ordering, idempotent retries, pagination) without requiring Docker/
Postgres to be running -- useful for fast local iteration and CI. The
Docker Compose setup with real Postgres is still the source of truth for
Phase 1 deployment; this is a logic-correctness check, not a substitute
for it (e.g. the atomic UPDATE...RETURNING pattern is standard SQL and
works the same on SQLite, but true concurrent-load behavior should still
be verified against Postgres -- see tests/test_concurrency.py note).
"""
from __future__ import annotations

import asyncio
import uuid

from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "server"))

from app.db.models import Base, Room, RoomMember, User
from app.db.repository import DuplicateMessageError, MessageRepository
from app.core.auth import hash_password, verify_password, create_access_token, decode_access_token
from app.core.rate_limiter import TokenBucketRateLimiter


async def main():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    SessionLocal = async_sessionmaker(bind=engine, expire_on_commit=False)

    # ── Test 1: password hashing roundtrip ──────────────────
    pw_hash = hash_password("correct horse battery staple")
    assert verify_password("correct horse battery staple", pw_hash)
    assert not verify_password("wrong password", pw_hash)
    print("PASS: password hashing roundtrip")

    # ── Test 2: JWT issue + decode roundtrip ────────────────
    token = create_access_token(user_id="user-123", username="alice")
    claims = decode_access_token(token)
    assert claims["sub"] == "user-123"
    assert claims["username"] == "alice"
    print("PASS: JWT issue/decode roundtrip")

    # ── Test 3: create users + room, send messages, verify seq ordering ──
    async with SessionLocal() as session:
        alice = User(id=str(uuid.uuid4()), username="alice", password_hash=pw_hash)
        bob = User(id=str(uuid.uuid4()), username="bob", password_hash=pw_hash)
        session.add_all([alice, bob])
        await session.flush()

        room = Room(id=str(uuid.uuid4()), name="general")
        session.add(room)
        await session.flush()

        session.add(RoomMember(id=str(uuid.uuid4()), room_id=room.id, user_id=alice.id))
        session.add(RoomMember(id=str(uuid.uuid4()), room_id=room.id, user_id=bob.id))
        await session.commit()

        repo = MessageRepository(session)

        m1 = await repo.append(room.id, alice.id, client_msg_id=str(uuid.uuid4()), body="hello bob")
        m2 = await repo.append(room.id, bob.id, client_msg_id=str(uuid.uuid4()), body="hi alice")
        m3 = await repo.append(room.id, alice.id, client_msg_id=str(uuid.uuid4()), body="how are you")

        assert m1.seq == 1
        assert m2.seq == 2
        assert m3.seq == 3
        print("PASS: messages get strictly increasing per-room seq numbers")

        # ── Test 4: idempotent retry (same client_msg_id) doesn't duplicate ──
        dup_client_id = str(uuid.uuid4())
        await repo.append(room.id, alice.id, client_msg_id=dup_client_id, body="duplicate-prone message")
        try:
            await repo.append(room.id, alice.id, client_msg_id=dup_client_id, body="duplicate-prone message")
            raise AssertionError("expected DuplicateMessageError on retried client_msg_id")
        except DuplicateMessageError:
            print("PASS: retried send with same client_msg_id raises DuplicateMessageError (idempotent)")

        # ── Test 5: pagination ──────────────────────────────
        page = await repo.get_page(room.id, limit=2)
        assert len(page) == 2
        assert page[0].seq > page[1].seq  # newest first
        print("PASS: pagination returns newest-first, respects limit")

        # ── Test 6: reconnect replay (get_since) ────────────
        missed = await repo.get_since(room.id, after_seq=1)
        assert all(m.seq > 1 for m in missed)
        assert [m.seq for m in missed] == sorted(m.seq for m in missed)  # ascending order for replay
        print("PASS: get_since returns ascending-order replay of missed messages")

    # ── Test 7: rate limiter behavior ───────────────────────
    limiter = TokenBucketRateLimiter(capacity=3, refill_per_second=1000)  # fast refill for test speed
    key = "user-x"
    assert limiter.allow(key) is True
    assert limiter.allow(key) is True
    assert limiter.allow(key) is True
    assert limiter.allow(key) is False  # capacity exhausted
    await asyncio.sleep(0.01)  # let it refill (1000/s -> plenty in 10ms)
    assert limiter.allow(key) is True
    print("PASS: token bucket rate limiter enforces capacity and refills over time")

    # ── Test 8: concurrent sends to the same room get unique, gapless-ish seq ──
    async with SessionLocal() as session2:
        repo2 = MessageRepository(session2)

        async def send_one(i: int):
            async with SessionLocal() as s:
                r = MessageRepository(s)
                return await r.append(room.id, alice.id, client_msg_id=str(uuid.uuid4()), body=f"concurrent {i}")

        results = await asyncio.gather(*[send_one(i) for i in range(20)])
        seqs = sorted(m.seq for m in results)
        assert len(seqs) == len(set(seqs)), "seq numbers must be unique even under concurrency"
        print(f"PASS: 20 concurrent sends to same room produced 20 unique seq numbers (max seq={seqs[-1]})")

    await engine.dispose()
    print("\nALL INTEGRATION TESTS PASSED")


if __name__ == "__main__":
    asyncio.run(main())
