"""
Local connection registry: tracks which users have an active WebSocket
connection on THIS server instance, and which rooms they're subscribed to.

This is intentionally per-process, in-memory state -- it does NOT know
about connections on other server instances. That's the whole point of
the Kafka fanout design (see app/kafka_io/): each instance only needs to
answer "is this user connected to ME?", and Kafka consumption is what
makes every instance see every message so it can ask that local question.

A user can have multiple simultaneous connections (e.g. open in two
browser tabs, or web + mobile) -- we fan out to all of a user's local
sockets, not just one.
"""
from __future__ import annotations

import asyncio
from collections import defaultdict

from fastapi import WebSocket


class ConnectionRegistry:
    def __init__(self):
        # user_id -> set of live WebSocket connections for that user on
        # this instance
        self._user_connections: dict[str, set[WebSocket]] = defaultdict(set)
        # room_id -> set of user_ids that have at least one local
        # connection currently "in" that room (i.e. actively viewing it)
        self._room_subscribers: dict[str, set[str]] = defaultdict(set)
        self._lock = asyncio.Lock()

    async def connect(self, user_id: str, ws: WebSocket) -> None:
        async with self._lock:
            self._user_connections[user_id].add(ws)

    async def disconnect(self, user_id: str, ws: WebSocket) -> None:
        async with self._lock:
            conns = self._user_connections.get(user_id)
            if conns is not None:
                conns.discard(ws)
                if not conns:
                    del self._user_connections[user_id]
            # Remove this user from any room subscriber sets if they have
            # no remaining connections at all on this instance.
            if user_id not in self._user_connections:
                for subscribers in self._room_subscribers.values():
                    subscribers.discard(user_id)

    async def subscribe_room(self, user_id: str, room_id: str) -> None:
        async with self._lock:
            self._room_subscribers[room_id].add(user_id)

    async def unsubscribe_room(self, user_id: str, room_id: str) -> None:
        async with self._lock:
            self._room_subscribers[room_id].discard(user_id)

    def is_locally_connected(self, user_id: str) -> bool:
        return bool(self._user_connections.get(user_id))

    def local_sockets_for_user(self, user_id: str) -> list[WebSocket]:
        return list(self._user_connections.get(user_id, ()))

    def local_room_members(self, room_id: str) -> list[str]:
        """user_ids that are both subscribed to this room AND have a live
        local connection -- used to decide who on THIS instance should
        receive a fanned-out message."""
        return [
            uid
            for uid in self._room_subscribers.get(room_id, ())
            if uid in self._user_connections
        ]

    def local_user_count(self) -> int:
        return len(self._user_connections)

    def local_connection_count(self) -> int:
        return sum(len(s) for s in self._user_connections.values())


# Process-wide singleton -- one registry per server instance/process.
registry = ConnectionRegistry()
