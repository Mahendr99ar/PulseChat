"""
Kafka producer: publishes a message event after it's been durably
persisted to Postgres, so every server instance's consumer (including
this one) can fan it out to its own locally-connected sockets.

Design choice: publish AFTER the DB write succeeds (not before, and not
in parallel). This means a message is only ever announced over Kafka if
it's already safely durable -- if Kafka is briefly unavailable, the
sender still gets their DB-backed ack, and message delivery to *other*
currently-connected users is what's delayed/lost for that brief window,
not the message itself. Reconnect-replay (get_since) is what makes that
window's lost fanout self-healing: any user who was offline or whose
fanout was missed will receive the message during their next
'resume_from_seq' join.

Partitioning by room_id (not random/round-robin) is deliberate: Kafka
guarantees ordering only WITHIN a partition. Keying by room_id means all
messages for a given room land in the same partition and are consumed in
the order they were produced, which preserves the per-room seq ordering
that clients depend on. Without this, two messages for the same room
could land on different partitions and be delivered out of order to a
consumer reading from both.
"""
from __future__ import annotations

import json
import logging
from typing import Optional

from app.core.config import get_settings

logger = logging.getLogger("chat.kafka.producer")

settings = get_settings()

try:
    from aiokafka import AIOKafkaProducer
except ImportError:  # pragma: no cover - aiokafka is an optional Phase 3 dependency
    AIOKafkaProducer = None  # type: ignore


class MessageEventProducer:
    """Thin wrapper so the rest of the app depends on this interface, not
    directly on aiokafka -- makes it easy to swap/mock in tests, and
    keeps Phase 1/2 (no Kafka) and Phase 3 (Kafka) code paths cleanly
    separated behind one seam."""

    def __init__(self):
        self._producer: Optional["AIOKafkaProducer"] = None

    async def start(self) -> None:
        if AIOKafkaProducer is None:
            logger.warning("aiokafka not installed; MessageEventProducer running in no-op mode")
            return
        self._producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",  # wait for the broker to confirm the write is replicated, not just received
            enable_idempotence=True,  # avoids duplicate delivery on producer-side retries
        )
        await self._producer.start()
        logger.info("Kafka producer started, bootstrap=%s", settings.kafka_bootstrap_servers)

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()

    async def publish_message_event(self, room_id: str, payload: dict) -> None:
        if self._producer is None:
            logger.debug("Kafka producer not started (Phase 1/2 mode) -- skipping publish for room %s", room_id)
            return
        # key=room_id ensures all events for this room go to the same
        # partition, preserving per-room ordering for consumers.
        await self._producer.send_and_wait(settings.kafka_topic_messages, key=room_id, value=payload)


# Process-wide singleton, started/stopped in the FastAPI lifespan hooks.
message_event_producer = MessageEventProducer()
