"""
Kafka consumer: runs as a background task on EVERY server instance.
Every instance is in the same consumer group (settings.kafka_consumer_group)
but Kafka's consumer-group rebalancing means each PARTITION is only
consumed by one consumer in the group at a time -- so this is not "every
instance sees every message," it's "every message is seen by exactly one
instance's consumer task at delivery time," same as any Kafka consumer
group.

Wait -- doesn't that break fanout to instances OTHER than the one that
happens to own that partition?

This is the key design decision worth being able to explain out loud:
group-based consumption is wrong for this use case, and deliberately NOT
used here for delivery. Instead, each server instance runs its OWN
independent consumer with a UNIQUE consumer group id
(`{kafka_consumer_group}-{instance_id}`), not the shared group id. This
means every instance gets its own full copy of the topic's messages
(like a broadcast/fanout topic), which is exactly what's needed: each
instance must see every message so it can check "is the target room's
member connected to ME specifically?" and deliver locally if so. The
`kafka_consumer_group` setting name is intentionally instance-suffixed
below to make this non-obvious-but-correct choice explicit rather than
hiding it.
"""
from __future__ import annotations

import asyncio
import json
import logging

from app.core.config import get_settings
from app.ws.handler import _fanout_to_room  # reuse the exact same local-delivery logic

logger = logging.getLogger("chat.kafka.consumer")

settings = get_settings()

try:
    from aiokafka import AIOKafkaConsumer
except ImportError:  # pragma: no cover
    AIOKafkaConsumer = None  # type: ignore


class MessageEventConsumer:
    def __init__(self):
        self._consumer: "AIOKafkaConsumer | None" = None
        self._task: asyncio.Task | None = None
        self._running = False

    async def start(self) -> None:
        if AIOKafkaConsumer is None:
            logger.warning("aiokafka not installed; MessageEventConsumer running in no-op mode")
            return

        # Unique group id per instance -- see module docstring for why
        # this must NOT be the shared group id.
        group_id = f"{settings.kafka_consumer_group}-{settings.instance_id}"

        self._consumer = AIOKafkaConsumer(
            settings.kafka_topic_messages,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=group_id,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            key_deserializer=lambda k: k.decode("utf-8") if k else None,
            auto_offset_reset="latest",  # new instances don't replay all history on join, just see new events
            enable_auto_commit=True,
        )
        await self._consumer.start()
        self._running = True
        self._task = asyncio.create_task(self._consume_loop())
        logger.info("Kafka consumer started, group_id=%s", group_id)

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
        if self._consumer is not None:
            await self._consumer.stop()

    async def _consume_loop(self) -> None:
        assert self._consumer is not None
        try:
            async for record in self._consumer:
                room_id = record.key
                payload = record.value
                try:
                    # Deliver to whichever of this room's members happen
                    # to be connected to THIS instance. Members connected
                    # elsewhere are handled by their own instance's
                    # identical consumer loop processing this same event.
                    await _fanout_to_room(room_id, payload)
                except Exception:
                    logger.exception("error delivering fanned-out message for room %s", room_id)
        except asyncio.CancelledError:
            pass


message_event_consumer = MessageEventConsumer()
