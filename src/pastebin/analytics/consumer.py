import asyncio

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from pastebin.analytics.processor import process_records
from pastebin.core.logging import get_logger
from pastebin.events.producer import EventProducer, KafkaUnavailableError
from pastebin.events.topics import PASTE_EVENTS_DLQ
from pastebin.outbox.publisher import wait_or_stop

logger = get_logger(__name__)

# DLQ publication can fail with KafkaUnavailableError/TimeoutError, which are not
# KafkaError subclasses; all of these are recoverable and must not crash the loop.
RECOVERABLE_BATCH_ERRORS = (
    SQLAlchemyError,
    KafkaError,
    KafkaUnavailableError,
    TimeoutError,
    OSError,
)


async def consume_batch(
    consumer: AIOKafkaConsumer,
    session_factory: async_sessionmaker[AsyncSession],
    producer: EventProducer,
) -> int:
    """DB commit first, offset commit second -> redelivery on crash, dedupe makes it safe.

    Any recoverable failure (DB down, DLQ publish failure) seeks the whole batch back
    and re-raises without committing offsets: no message is acknowledged before it is
    handled, and redelivery after recovery is safe because effects are deduplicated.
    """
    batch = await consumer.getmany(timeout_ms=1000, max_records=500)
    records = [record for partition_records in batch.values() for record in partition_records]
    if not records:
        return 0

    async def dlq_send(value: bytes, reason: str) -> None:
        await producer.send_raw(PASTE_EVENTS_DLQ, value, None, [("error", reason.encode()[:500])])

    try:
        processed = await process_records(records, session_factory, dlq_send)
    except RECOVERABLE_BATCH_ERRORS:
        for tp, partition_records in batch.items():
            consumer.seek(tp, partition_records[0].offset)
        raise
    await consumer.commit()
    return processed


async def run_consumer(
    consumer: AIOKafkaConsumer,
    session_factory: async_sessionmaker[AsyncSession],
    producer: EventProducer,
    stop_event: asyncio.Event,
) -> None:
    backoff = 1.0
    while not stop_event.is_set():
        try:
            count = await consume_batch(consumer, session_factory, producer)
            backoff = 1.0
            if count:
                logger.info("events_processed", count=count)
        except RECOVERABLE_BATCH_ERRORS as exc:
            logger.warning("consumer_batch_failed", error=str(exc), retry_in=backoff)
            await wait_or_stop(stop_event, backoff)
            backoff = min(backoff * 2, 30.0)
