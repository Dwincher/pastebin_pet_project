import json
from datetime import UTC, datetime, timedelta

from sqlalchemy import text

from tests.helpers import BrokenRedis, create_paste


async def test_second_read_served_from_cache(client, app, auth_headers, query_counter) -> None:
    created = await create_paste(client, auth_headers)
    pid = created["public_id"]
    first = await client.get(f"/api/v1/pastes/{pid}")
    assert first.status_code == 200

    query_counter["selects"] = 0
    query_counter["statements"].clear()
    second = await client.get(f"/api/v1/pastes/{pid}")
    assert second.status_code == 200
    assert second.json() == first.json()
    # One lightweight authoritative access check; content is served from Redis, not PG.
    assert query_counter["selects"] == 1
    assert all("content" not in s for s in query_counter["statements"])
    assert await app.state.redis.get(f"paste:{pid}") is not None


async def test_patch_invalidates_cache(client, app, auth_headers) -> None:
    created = await create_paste(client, auth_headers, content="v1")
    pid = created["public_id"]
    await client.get(f"/api/v1/pastes/{pid}")
    assert await app.state.redis.get(f"paste:{pid}") is not None

    await client.patch(f"/api/v1/pastes/{pid}", json={"content": "v2"}, headers=auth_headers)
    assert await app.state.redis.get(f"paste:{pid}") is None

    response = await client.get(f"/api/v1/pastes/{pid}")
    assert response.json()["content"] == "v2"


async def test_delete_invalidates_cache(client, app, auth_headers) -> None:
    created = await create_paste(client, auth_headers)
    pid = created["public_id"]
    await client.get(f"/api/v1/pastes/{pid}")
    await client.delete(f"/api/v1/pastes/{pid}", headers=auth_headers)
    assert await app.state.redis.get(f"paste:{pid}") is None
    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 404


async def test_ttl_capped_by_expiration(client, app, auth_headers) -> None:
    created = await create_paste(client, auth_headers, expires_in="10m")
    pid = created["public_id"]
    await client.get(f"/api/v1/pastes/{pid}")
    ttl = await app.state.redis.ttl(f"paste:{pid}")
    assert 0 < ttl <= 600


async def test_never_expiring_paste_gets_base_ttl(client, app, auth_headers) -> None:
    created = await create_paste(client, auth_headers, expires_in="never")
    pid = created["public_id"]
    await client.get(f"/api/v1/pastes/{pid}")
    ttl = await app.state.redis.ttl(f"paste:{pid}")
    assert 250 < ttl <= 300


async def test_cached_entry_not_served_after_expiry(client, app, auth_headers, session) -> None:
    created = await create_paste(client, auth_headers, expires_in="10m")
    pid = created["public_id"]
    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 200

    # Simulate time passing for both the DB row and the cached copy.
    await session.execute(
        text("UPDATE pastes SET expires_at = now() - interval '1 hour' WHERE public_id = :pid"),
        {"pid": pid},
    )
    await session.commit()
    key = f"paste:{pid}"
    cached = json.loads(await app.state.redis.get(key))
    cached["expires_at"] = (datetime.now(UTC) - timedelta(hours=1)).isoformat()
    await app.state.redis.set(key, json.dumps(cached), ex=600)

    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 404


async def test_private_paste_never_cached(client, app, auth_headers) -> None:
    created = await create_paste(client, auth_headers, visibility="private")
    pid = created["public_id"]
    assert (await client.get(f"/api/v1/pastes/{pid}", headers=auth_headers)).status_code == 200
    assert await app.state.redis.get(f"paste:{pid}") is None


async def test_reads_and_writes_survive_redis_outage(
    client, app, auth_headers, monkeypatch
) -> None:
    created = await create_paste(client, auth_headers, content="resilient")
    pid = created["public_id"]
    broken = BrokenRedis()
    monkeypatch.setattr(app.state, "redis", broken)
    monkeypatch.setattr(app.state.paste_cache, "redis", broken)

    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 200
    assert (
        await client.patch(
            f"/api/v1/pastes/{pid}", json={"content": "still works"}, headers=auth_headers
        )
    ).status_code == 200
    assert (await client.get(f"/api/v1/pastes/{pid}")).json()["content"] == "still works"
    assert (await client.delete(f"/api/v1/pastes/{pid}", headers=auth_headers)).status_code == 204
