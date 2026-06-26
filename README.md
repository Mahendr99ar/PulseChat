# PulseChat — Distributed Real-Time Messaging System

A horizontally-scalable, real-time chat backend built to demonstrate
production-grade distributed systems patterns: WebSocket fanout across
multiple stateless server instances via Kafka, message ordering
guarantees, presence tracking, reconnection/replay, and load-tested
throughput numbers.

This is **not** a UI showcase — the chat UI is intentionally minimal. The
project exists to demonstrate backend/infra engineering: the same
"how do you fan out a message to a user connected to a different server"
problem that comes up in real System Design interviews (Slack, Discord,
WhatsApp).

## Why this architecture

A single WebSocket server can hold maybe tens of thousands of connections
before it becomes a bottleneck (file descriptors, CPU, memory). Real chat
systems run **many stateless WebSocket server instances** behind a load
balancer. The hard problem this creates:

> User A is connected to Server 1. User B is connected to Server 2.
> User A sends a message to User B. How does Server 1 get that message
> to Server 2, which is the only server holding User B's live connection?

This project solves it the way production systems do: **every server
instance also runs as a Kafka consumer**. When Server 1 receives a
message, it publishes it to a Kafka topic. Every server instance
(including Server 1 itself) consumes from that topic and checks its own
local WebSocket connection registry — if the target user is connected
*to that instance*, it pushes the message down the socket. If not, it's a
no-op on that instance. This decouples "who sent the message" from
"who needs to receive it" completely, and lets you add/remove server
instances without any of them needing to know about each other directly.

## Architecture diagram

```
┌──────────┐        ┌──────────────────────────────────────────┐
│  Client  │◄──WS──►│  Nginx (Load Balancer, sticky by conn)    │
└──────────┘        └───────────────┬────────────────┬─────────┘
                                     │                │
                         ┌───────────▼───────┐ ┌──────▼────────────┐
                         │  Chat Server #1    │ │  Chat Server #2    │
                         │  - WS connections   │ │  - WS connections   │
                         │  - Kafka producer   │ │  - Kafka producer   │
                         │  - Kafka consumer   │ │  - Kafka consumer   │
                         └─────────┬──────────┘ └─────────┬──────────┘
                                   │   produce/consume      │
                                   ▼                        ▼
                         ┌──────────────────────────────────────┐
                         │     Kafka  (topic: chat.messages)     │
                         │     partitioned by room_id            │
                         └──────────────────┬─────────────────────┘
                                            │
                         ┌──────────────────▼─────────────────────┐
                         │   PostgreSQL (durable message log,      │
                         │   users, rooms, presence)                │
                         └──────────────────────────────────────────┘
```

## What's implemented (by phase)

- **Phase 1 (this commit):** single-server real-time chat — WebSocket
  connection handling, JWT auth, room-based messaging, message
  persistence in Postgres, basic presence.
- **Phase 2:** delivery acknowledgment (sent/delivered/read), per-room
  monotonic sequence numbers for ordering, reconnect + missed-message
  replay, pagination, token-bucket rate limiting.
- **Phase 3:** Kafka-based cross-server fanout, multi-instance Docker
  Compose setup, Nginx load balancing.
- **Phase 4:** Locust load tests with published throughput/latency
  numbers, Prometheus + Grafana dashboards, failure-injection tests
  (kill a server instance mid-conversation, verify the system recovers).

See `docs/` for the design doc per phase and the load-test report once
Phase 4 is complete.

## Running (Phase 1)

```bash
cd server
pip install -r requirements.txt
docker compose -f ../docker/docker-compose.phase1.yml up -d   # postgres only for now
alembic upgrade head
uvicorn app.main:app --reload
```

Open two browser tabs at `client/index.html` (or use the included CLI
client in `client/cli_client.py`) to test real-time delivery between two
users.

## Tech stack

- **Backend:** Python, FastAPI, native `websockets` (via Starlette/FastAPI's WebSocket support)
- **Message broker:** Apache Kafka (`aiokafka`) — introduced in Phase 3
- **Database:** PostgreSQL + SQLAlchemy (async) + Alembic migrations
- **Auth:** JWT
- **Load testing:** Locust
- **Observability:** Prometheus + Grafana (Phase 4)
- **Containerization:** Docker + Docker Compose
