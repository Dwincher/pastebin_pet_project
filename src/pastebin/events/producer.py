import asyncio
import contextlib
import time

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from pastebin.core.logging import get_logger
from pastebin.events.schemas import EventEnvelope

logger = get_logger(__name__)


class KafkaUnavailableError(Exception):
    pass


class EventProducer:
    """Lazy-starting producer: the API must start and serve even when Kafka is down."""

    def __init__(self, bootstrap_servers: str) -> None:
        self.bootstrap_servers = bootstrap_servers
        self._producer: AIOKafkaProducer | None = None
        self._lock = asyncio.Lock()
        self._cooldown_until = 0.0

    async def _ensure_started(self) -> AIOKafkaProducer:
        if self._producer is not None:
            return self._producer
        async with self._lock:
            if self._producer is not None:
                return self._producer
            if time.monotonic() < self._cooldown_until:
                raise KafkaUnavailableError("kafka connect cooldown active")
            producer = AIOKafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                acks="all",
                enable_idempotence=True,
                request_timeout_ms=5000,
                linger_ms=5,
            )
            try:
                await asyncio.wait_for(producer.start(), timeout=3.0)
            except (KafkaError, OSError, TimeoutError) as exc:
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(producer.stop(), timeout=2.0)
                self._cooldown_until = time.monotonic() + 10.0
                raise KafkaUnavailableError(str(exc)) from exc
            self._producer = producer
            return producer

    async def send_reliable(self, topic: str, envelope: EventEnvelope) -> None:
        """Await broker acks; raise on any failure (used by the outbox publisher)."""
        producer = await self._ensure_started()
        await asyncio.wait_for(
            producer.send_and_wait(
                topic,
                value=envelope.model_dump_json().encode(),
                key=envelope.aggregate_id.encode(),
            ),
            timeout=5.0,
        )

    async def send_raw(
        self, topic: str, value: bytes, key: bytes | None, headers: list[tuple[str, bytes]]
    ) -> None:
        producer = await self._ensure_started()
        await asyncio.wait_for(
            producer.send_and_wait(topic, value=value, key=key, headers=headers), timeout=5.0
        )

    async def send_best_effort(self, topic: str, envelope: EventEnvelope) -> bool:
        """At-most-once: failures are logged, never raised (used for view events)."""
        try:
            await self.send_reliable(topic, envelope)
        except (KafkaError, KafkaUnavailableError, TimeoutError, OSError) as exc:
            logger.warning("event_publish_dropped", topic=topic, error=str(exc))
            return False
        return True

    async def stop(self) -> None:
        if self._producer is not None:
            with contextlib.suppress(Exception):
                await self._producer.stop()
            self._producer = None
