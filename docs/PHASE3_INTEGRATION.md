# Phase 3 Integration Guide — wiring in Kafka fanout

This documents the exact, minimal changes to take the Phase 1/2
single-instance system (`app/ws/handler.py` fanning out via the local
`ConnectionRegistry` only) to the Phase 3 multi-instance design with
Kafka-based cross-server fanout. Keeping this as an explicit diff-style
guide (rather than just shipping it pre-wired) is intentional: it's the
clearest way to demonstrate understanding of *why* each change is needed,
which is exactly what gets asked about in interviews.

## 1. Start/stop the Kafka producer + consumer with the app lifecycle

In `app/main.py`, add a lifespan handler:

```python
from contextlib import asynccontextmanager
from app.kafka_io.producer import message_event_producer
from app.kafka_io.consumer import message_event_consumer

@asynccontextmanager
async def lifespan(app: FastAPI):
    await message_event_producer.start()
    await message_event_consumer.start()
    yield
    await message_event_consumer.stop()
    await message_event_producer.stop()

app = FastAPI(title="PulseChat", lifespan=lifespan, ...)
```

## 2. Replace the direct local fanout call with a Kafka publish

In `app/ws/handler.py`, inside `_handle_send_message`, after persisting
the message and acking the sender, the current Phase 1/2 line is:

```python
payload = WSOutboundNewMessage(message=response).model_dump()
await _fanout_to_room(msg.room_id, payload, exclude_user_id=user_id)
```

Phase 3 replaces that with:

```python
from app.kafka_io.producer import message_event_producer

payload = WSOutboundNewMessage(message=response).model_dump()
await message_event_producer.publish_message_event(msg.room_id, payload)
```

Note `exclude_user_id` is intentionally dropped here -- once fanout goes
through Kafka, the *sending* instance's own consumer will also receive
this event back (since every instance subscribes to the full topic, see
`app/kafka_io/consumer.py` docstring). The sender's own client already
got their state update via the `message_ack` sent directly in the same
handler, so receiving the broadcast copy too is harmless (the UI should
treat `message_ack` and `new_message` for a message the user just sent as
idempotent / can de-dupe by `client_msg_id` if you want to avoid a
visual double-render -- a one-line client-side check).

## 3. The consumer delivers locally — no other change needed

`app/kafka_io/consumer.py`'s `_consume_loop` already calls the exact same
`_fanout_to_room` function `handler.py` uses internally, so there's no
duplicated delivery logic to maintain in two places. This was a
deliberate seam left in Phase 1 specifically so this swap is additive,
not a rewrite.

## 4. Presence becomes a Kafka topic too (not covered above, same pattern)

`_broadcast_presence` in `handler.py` has a Phase 1/2 caveat documented
in its own docstring: it only knows about local connections, so "is this
user online" is only accurate per-instance. For Phase 3:

- Publish presence changes to `chat.presence` (already defined in
  `Settings.kafka_topic_presence`) the same way messages are published.
- Each instance's presence consumer updates a **shared** online-user
  count (e.g. in Redis: `INCR`/`DECR` on connect/disconnect, so the
  count is correct across instances) rather than relying on local-only
  state.
- A user is reported "offline" only when their global connection count
  across ALL instances hits zero, not just when it hits zero on one
  instance.

## 5. Verifying this actually works (the demo that matters)

With `docker-compose.phase3.yml` running:

1. Open the demo client twice, pointed at `http://localhost:8080`
   (the Nginx load balancer, NOT directly at :8001/:8002).
2. Nginx round-robins connections, so the two browser tabs will very
   likely land on *different* chat-server containers.
3. Send a message from tab 1. It must appear in tab 2.
4. Check each container's logs (`docker logs pulsechat-server-1` /
   `-2`) — you should see the *producer* log line on whichever instance
   the sender landed on, and the *consumer* delivery happen on both
   instances (each instance's consumer receives every message, but only
   the instance with the recipient's live socket actually pushes it down
   a WebSocket — the other instance's `_fanout_to_room` call is a no-op
   because `local_room_members()` returns nothing for that instance).

This is the concrete, observable proof of the cross-server fanout working
end-to-end — and exactly what to walk an interviewer through if asked
"how does this scale past one machine."
