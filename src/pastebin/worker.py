"""Background worker: outbox publisher + analytics consumer + maintenance.

One process, three asyncio tasks (ADR-0009). Fail-fast: a crashed loop terminates
the process and the container restart policy brings it back.
"""

import asyncio
import contextlib
import signal

from aiokafka import AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import KafkaError, TopicAlreadyExistsError
from sqlalchemy.ext.asyncio import async_sessionmaker

from pastebin.analytics.consumer import run_consumer
from pastebin.analytics.maintenance import run_maintenance
from pastebin.core.config import get_settings
from pastebin.core.logging import configure_logging, get_logger
from pastebin.db.session import create_engine
from pastebin.events.producer import EventProducer
from pastebin.events.topics import PASTE_EVENTS, PASTE_VIEWS, RETENTION_MS
from pastebin.outbox.publisher import run_outbox_publisher

logger = get_logger(__name__)


async def ensure_topics(bootstrap_servers: str) -> None:
    while True:
        admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap_servers)
        try:
            await admin.start()
            topics = [
                NewTopic(
                    name=name,
                    num_partitions=3,
                    replication_factor=1,
                    topic_configs={"retention.ms": str(retention)},
                )
                for name, retention in RETENTION_MS.items()
            ]
            try:
                await admin.create_topics(topics)
                logger.info("kafka_topics_created", topics=[t.name for t in topics])
            except TopicAlreadyExistsError:
                pass
            return
        except (KafkaError, OSError) as exc:
            logger.warning("kafka_not_ready", error=str(exc))
            await asyncio.sleep(2.0)
        finally:
            with contextlib.suppress(Exception):
                await admin.close()


async def amain() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_engine(settings)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    producer = EventProducer(settings.kafka_bootstrap_servers)

    await ensure_topics(settings.kafka_bootstrap_servers)
    consumer = AIOKafkaConsumer(
        PASTE_EVENTS,
        PASTE_VIEWS,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id="analytics-worker",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=500,
    )
    await consumer.start()
    logger.info("worker_started")

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    try:
        await asyncio.gather(
            run_outbox_publisher(session_factory, producer, stop),
            run_consumer(consumer, session_factory, producer, stop),
            run_maintenance(session_factory, stop),
        )
    finally:
        await consumer.stop()
        await producer.stop()
        await engine.dispose()
        logger.info("worker_stopped")


def main() -> None:
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(amain())


if __name__ == "__main__":
    main()
