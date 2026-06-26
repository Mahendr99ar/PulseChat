# Getting Started — run this on your own machine

This guide assumes you've already got Python 3.11+ and Docker Desktop
installed (same as the previous project's setup steps).

## Phase 1: single server + Postgres

```bash
cd PulseChat
docker compose -f docker/docker-compose.phase1.yml up -d

cd server
pip install -r requirements.txt
cp .env.example .env   # edit JWT_SECRET to something random

alembic upgrade head     # creates all tables in Postgres

uvicorn app.main:app --reload --port 8000
```

Open `client/index.html` in two separate browser tabs:
1. In tab 1: sign up as `alice`, click "Create room", note the room id
   it prints in the log
2. In tab 2: sign up as `bob`, paste the same room id into the "room id"
   field
3. Both tabs: click "Connect WebSocket"
4. Send a message from either tab — it should appear in both

## Running the test suite

```bash
cd tests
pip install -r requirements.txt
pytest test_chat_system.py -v
```

These 12 tests run against an in-memory SQLite DB, so they work without
Docker/Postgres running — fast feedback loop while iterating.

## Phase 3: multi-instance + Kafka (after Phase 1/2 code changes from docs/PHASE3_INTEGRATION.md)

```bash
cd docker
docker compose -f docker-compose.phase3.yml up -d --build
```

This brings up: Postgres, Kafka (KRaft mode, no Zookeeper), two chat
server instances, Nginx load-balancing across them, and Prometheus +
Grafana. Point the demo client's "server-url" field at
`http://localhost:8080` (the Nginx port) instead of a single instance's
port, so connections actually get distributed across both servers —
that's what exercises the Kafka fanout path. See
`docs/PHASE3_INTEGRATION.md` section 5 for exactly how to verify it.

## Load testing

```bash
cd tests
locust -f locustfile.py --host http://localhost:8000
```

Open http://localhost:8089, set concurrent users + spawn rate, hit
Start. For a scripted headless run (used to generate the report numbers):

```bash
locust -f locustfile.py --host http://localhost:8000 \
    --users 500 --spawn-rate 50 --run-time 2m --headless \
    --csv=results/load_test
```

## Order to actually build this in (recommended)

Don't try to build all 4 phases at once. Suggested week-by-week:

1. **Week 1-2:** Get Phase 1 running exactly as described above — auth,
   single-server chat, Postgres persistence. Get the 12 pytest tests
   passing. This alone is already demo-able.
2. **Week 3-4:** Add the Phase 2 pieces not yet wired into the demo:
   actually persist `last_read_seq` on read receipts (currently only
   broadcast, not saved — see the comment in `_handle_read_receipt`),
   add reconnect handling on the client side (auto-reconnect WebSocket +
   call `join_room` with `resume_from_seq` from local state).
3. **Week 5-7:** Read `docs/PHASE3_INTEGRATION.md` and actually make
   those changes yourself (don't skip this by copy-pasting -- typing it
   out and debugging the inevitable issues is where the real
   understanding comes from, and that's what you'll be asked to explain
   in an interview). Get the Docker Compose Phase 3 stack running and
   demonstrate cross-server delivery.
4. **Week 8-10:** Load test it. Push it until something breaks (it
   will — that's useful data, not a failure). Document what broke, why,
   and what you'd do to fix it in a `LOAD_TEST_FINDINGS.md`. This kind
   of honest "here's where it falls over and why" writeup is often more
   impressive in an interview than a project that claims to have no
   limits.
5. **Week 11-12:** Polish — Grafana dashboards, README diagrams, record
   a short demo video, prepare to explain every design decision out loud
   without looking at the code.
