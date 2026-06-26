"""
Load test for PulseChat.

Locust's built-in HttpUser doesn't speak WebSocket natively, so this uses
a custom approach: REST calls (signup/login/create room) go through
Locust's HttpUser as usual (and get measured in Locust's standard
stats/charts), while the WebSocket connection + message loop is run
manually with the `websockets` library, with timing reported back into
Locust's event system via `self.environment.events.request.fire(...)` so
WS message round-trip latency shows up in the same Locust report/UI as
the REST calls.

Usage:
    cd tests
    locust -f locustfile.py --host http://localhost:8000

Then open http://localhost:8089, set number of users + spawn rate, and
start the test. For a headless run with specific numbers (used to
produce the report in evaluation/evaluation_report.md):

    locust -f locustfile.py --host http://localhost:8000 \
        --users 500 --spawn-rate 50 --run-time 2m --headless \
        --csv=results/load_test
"""
from __future__ import annotations

import asyncio
import json
import time
import uuid

import websockets
from locust import HttpUser, between, events, task
from locust.user import User


class ChatUser(HttpUser):
    """Each simulated user: signs up, creates (or joins) a shared room,
    connects over WebSocket, then sends messages at a steady pace while
    the load test runs."""

    wait_time = between(1, 3)

    def on_start(self):
        self.username = f"loadtest_{uuid.uuid4().hex[:10]}"
        self.password = "loadtest-password-123"

        resp = self.client.post(
            "/auth/signup",
            json={"username": self.username, "password": self.password},
            name="/auth/signup",
        )
        data = resp.json()
        self.token = data["access_token"]
        self.user_id = data["user_id"]

        # All simulated users join the SAME shared room, to stress the
        # fanout path (every send has to reach every other connected
        # user) rather than each user just round-tripping in isolation.
        room_resp = self.client.post(
            "/rooms",
            json={"name": "loadtest-room", "member_user_ids": [], "is_direct_message": False},
            headers={"Authorization": f"Bearer {self.token}"},
            name="/rooms [create-or-reuse]",
        )
        self.room_id = self._get_or_create_shared_room(room_resp)

        self.ws_url = self.host.replace("http", "ws") + f"/ws?token={self.token}"
        self._loop = asyncio.new_event_loop()
        self._ws = self._loop.run_until_complete(self._connect())

    _shared_room_id: str | None = None  # class-level, shared across all simulated users in this process

    def _get_or_create_shared_room(self, room_resp) -> str:
        if ChatUser._shared_room_id is None:
            ChatUser._shared_room_id = room_resp.json()["id"]
        return ChatUser._shared_room_id

    async def _connect(self):
        ws = await websockets.connect(self.ws_url)
        await ws.send(json.dumps({"type": "join_room", "room_id": self.room_id}))
        return ws

    @task
    def send_message(self):
        start = time.time()
        try:
            self._loop.run_until_complete(self._send_and_wait_ack())
            elapsed_ms = (time.time() - start) * 1000
            events.request.fire(
                request_type="WS",
                name="send_message",
                response_time=elapsed_ms,
                response_length=0,
                exception=None,
            )
        except Exception as e:
            elapsed_ms = (time.time() - start) * 1000
            events.request.fire(
                request_type="WS",
                name="send_message",
                response_time=elapsed_ms,
                response_length=0,
                exception=e,
            )

    async def _send_and_wait_ack(self):
        client_msg_id = str(uuid.uuid4())
        await self._ws.send(json.dumps({
            "type": "send_message",
            "room_id": self.room_id,
            "client_msg_id": client_msg_id,
            "body": f"load test message {client_msg_id[:8]}",
        }))
        # Wait for our own ack specifically (other fanned-out messages
        # from other simulated users may arrive interleaved on this same
        # socket if this user is also a "recipient" -- skip those).
        while True:
            raw = await asyncio.wait_for(self._ws.recv(), timeout=10)
            data = json.loads(raw)
            if data.get("type") == "message_ack" and data.get("client_msg_id") == client_msg_id:
                return

    def on_stop(self):
        if self._ws is not None:
            self._loop.run_until_complete(self._ws.close())
        self._loop.close()
