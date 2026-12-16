import asyncio
from types import SimpleNamespace
from typing import Any

import httpx
from redis.exceptions import RedisError

from pastebin.events.schemas import PASTE_VIEWED, PasteViewedPayload, build_envelope


def viewed_event(public_id: str):
    return build_envelope(
        PASTE_VIEWED, public_id, PasteViewedPayload(public_id=public_id, viewer_id=None)
    )


def record(envelope, offset: int = 0):
    return SimpleNamespace(
        topic="paste-views",
        partition=0,
        offset=offset,
        key=envelope.aggregate_id.encode(),
        value=envelope.model_dump_json().encode(),
    )


class BrokenRedis:
    """Stub simulating a Redis outage for fail-open tests."""

    async def get(self, *args: Any, **kwargs: Any) -> None:
        raise RedisError("connection lost")

    async def set(self, *args: Any, **kwargs: Any) -> None:
        raise RedisError("connection lost")

    async def delete(self, *args: Any, **kwargs: Any) -> None:
        raise RedisError("connection lost")

    async def ping(self) -> None:
        raise RedisError("connection lost")

    async def flushdb(self) -> None:
        raise RedisError("connection lost")

    async def eval(self, *args: Any, **kwargs: Any) -> None:
        raise RedisError("connection lost")


class CapturingProducer:
    """Stands in for EventProducer in API tests: records events, never touches Kafka."""

    def __init__(self) -> None:
        self.events: list[tuple[str, Any]] = []
        self.raw: list[tuple[str, bytes]] = []

    async def send_best_effort(self, topic: str, envelope: Any) -> bool:
        self.events.append((topic, envelope))
        return True

    async def send_reliable(self, topic: str, envelope: Any) -> None:
        self.events.append((topic, envelope))

    async def send_raw(
        self, topic: str, value: bytes, key: bytes | None, headers: list[tuple[str, bytes]]
    ) -> None:
        self.raw.append((topic, value))

    async def stop(self) -> None:
        pass


class FakeConsumer:
    """Replays a fixed batch; records seek/commit calls for offset-ordering assertions."""

    def __init__(self, batch: dict) -> None:
        self.batch = batch
        self.seeked: list = []
        self.committed = 0

    async def getmany(self, timeout_ms=None, max_records=None):
        # Real getmany always awaits I/O; yield so scheduled tasks (stop, recovery) can run.
        await asyncio.sleep(0)
        return self.batch

    def seek(self, tp, offset):
        self.seeked.append((tp, offset))

    async def commit(self):
        self.committed += 1


class DlqProducer:
    """Producer stub whose DLQ path (send_raw) can be switched to fail and recover."""

    def __init__(self) -> None:
        self.fail = False
        self.raw: list = []

    async def send_raw(self, topic, value, key, headers):
        from pastebin.events.producer import KafkaUnavailableError

        if self.fail:
            raise KafkaUnavailableError("kafka down")
        self.raw.append((topic, value))

    async def send_best_effort(self, topic, envelope):
        return True

    async def send_reliable(self, topic, envelope):
        pass

    async def stop(self):
        pass


async def create_paste(
    client: httpx.AsyncClient, headers: dict[str, str], **overrides: Any
) -> dict[str, Any]:
    payload: dict[str, Any] = {"content": "hello world", **overrides}
    response = await client.post("/api/v1/pastes", json=payload, headers=headers)
    assert response.status_code == 201, response.text
    data: dict[str, Any] = response.json()
    return data
