"""Regression tests for audit finding I3: DLQ publication failures must not crash
the worker, must not acknowledge unprocessed messages, and must recover after Kafka
returns (at-least-once delivery preserved).
"""

import asyncio
from types import SimpleNamespace

import pytest
from sqlalchemy import select

from pastebin.analytics.consumer import consume_batch, run_consumer
from pastebin.events.producer import KafkaUnavailableError
from pastebin.events.topics import PASTE_EVENTS_DLQ
from pastebin.pastes.models import Paste
from tests.helpers import DlqProducer, FakeConsumer, create_paste, record, viewed_event

TP = ("paste-views", 0)
POISON = SimpleNamespace(topic="paste-views", partition=0, offset=7, key=b"x", value=b"{bad")


async def test_dlq_failure_seeks_back_and_skips_commit(app) -> None:
    consumer = FakeConsumer({TP: [POISON]})
    producer = DlqProducer()
    producer.fail = True

    with pytest.raises(KafkaUnavailableError):
        await consume_batch(consumer, app.state.session_factory, producer)
    assert consumer.seeked == [(TP, 7)]
    assert consumer.committed == 0
    assert producer.raw == []


async def test_dlq_failure_then_recovery_publishes_and_commits(app) -> None:
    consumer = FakeConsumer({TP: [POISON]})
    producer = DlqProducer()
    producer.fail = True
    with pytest.raises(KafkaUnavailableError):
        await consume_batch(consumer, app.state.session_factory, producer)

    producer.fail = False
    await consume_batch(consumer, app.state.session_factory, producer)
    assert producer.raw == [(PASTE_EVENTS_DLQ, b"{bad")]
    assert consumer.committed == 1


async def test_mixed_batch_dlq_failure_acknowledges_nothing(
    client, app, auth_headers, session
) -> None:
    created = await create_paste(client, auth_headers)
    pid = created["public_id"]
    batch = {TP: [POISON, record(viewed_event(pid), offset=8)]}
    consumer = FakeConsumer(batch)
    producer = DlqProducer()
    producer.fail = True

    with pytest.raises(KafkaUnavailableError):
        await consume_batch(consumer, app.state.session_factory, producer)
    assert consumer.committed == 0
    paste = (await session.execute(select(Paste).where(Paste.public_id == pid))).scalar_one()
    assert paste.view_count == 0  # no partial effect from the failed batch

    producer.fail = False
    await consume_batch(consumer, app.state.session_factory, producer)
    session.expire_all()
    paste = (await session.execute(select(Paste).where(Paste.public_id == pid))).scalar_one()
    assert paste.view_count == 1
    assert len(producer.raw) == 1
    assert consumer.committed == 1


async def test_run_consumer_survives_dlq_outage_and_recovers(app) -> None:
    consumer = FakeConsumer({TP: [POISON]})
    producer = DlqProducer()
    producer.fail = True
    stop = asyncio.Event()

    async def recover_then_stop():
        await asyncio.sleep(0.1)
        producer.fail = False
        await asyncio.sleep(1.5)  # outlast the first 1 s backoff
        stop.set()

    await asyncio.gather(
        asyncio.wait_for(
            run_consumer(consumer, app.state.session_factory, producer, stop),
            timeout=10,
        ),
        recover_then_stop(),
    )
    assert producer.raw  # poison reached the DLQ after recovery
    assert consumer.committed >= 1
