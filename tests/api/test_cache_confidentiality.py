"""Regression tests: a stale cache entry must never bypass current access rules.

Covers the audit finding I2: public/unlisted -> private with failed invalidation,
deleted pastes with failed invalidation, and stale repopulation races.
"""

import json

from redis.exceptions import RedisError

from tests.helpers import create_paste


async def _break_cache_delete(app, monkeypatch) -> None:
    async def failed_delete(*args, **kwargs):
        raise RedisError("connection lost during invalidation")

    monkeypatch.setattr(app.state.paste_cache.redis, "delete", failed_delete)


async def test_public_to_private_failed_invalidation_anonymous_404(
    client, app, auth_headers, other_auth_headers, monkeypatch
) -> None:
    created = await create_paste(client, auth_headers, visibility="public", content="was public")
    pid = created["public_id"]
    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 200
    assert await app.state.redis.get(f"paste:{pid}") is not None

    await _break_cache_delete(app, monkeypatch)
    response = await client.patch(
        f"/api/v1/pastes/{pid}", json={"visibility": "private"}, headers=auth_headers
    )
    assert response.status_code == 200
    # Invalidation failed: the stale public entry is still in Redis.
    assert await app.state.redis.get(f"paste:{pid}") is not None

    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 404
    assert (
        await client.get(f"/api/v1/pastes/{pid}", headers=other_auth_headers)
    ).status_code == 404
    owner = await client.get(f"/api/v1/pastes/{pid}", headers=auth_headers)
    assert owner.status_code == 200
    assert owner.json()["visibility"] == "private"


async def test_unlisted_to_private_failed_invalidation_anonymous_404(
    client, app, auth_headers, monkeypatch
) -> None:
    created = await create_paste(client, auth_headers, visibility="unlisted")
    pid = created["public_id"]
    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 200

    await _break_cache_delete(app, monkeypatch)
    assert (
        await client.patch(
            f"/api/v1/pastes/{pid}", json={"visibility": "private"}, headers=auth_headers
        )
    ).status_code == 200
    assert await app.state.redis.get(f"paste:{pid}") is not None

    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 404


async def test_deleted_paste_not_served_from_stale_cache(
    client, app, auth_headers, monkeypatch
) -> None:
    created = await create_paste(client, auth_headers, visibility="public")
    pid = created["public_id"]
    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 200

    await _break_cache_delete(app, monkeypatch)
    assert (await client.delete(f"/api/v1/pastes/{pid}", headers=auth_headers)).status_code == 204
    assert await app.state.redis.get(f"paste:{pid}") is not None

    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 404
    assert (await client.get(f"/api/v1/pastes/{pid}", headers=auth_headers)).status_code == 404


async def test_stale_repopulation_cannot_resurrect_private_paste(client, app, auth_headers) -> None:
    created = await create_paste(client, auth_headers, visibility="public", content="v1")
    pid = created["public_id"]
    first = await client.get(f"/api/v1/pastes/{pid}")
    stale_payload = first.json()

    assert (
        await client.patch(
            f"/api/v1/pastes/{pid}", json={"visibility": "private"}, headers=auth_headers
        )
    ).status_code == 200
    assert await app.state.redis.get(f"paste:{pid}") is None

    # Simulate a concurrent reader repopulating the cache with the pre-update value
    # after the invalidation (the classic cache-aside race).
    await app.state.redis.set(f"paste:{pid}", json.dumps(stale_payload), ex=300)

    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 404
    owner = await client.get(f"/api/v1/pastes/{pid}", headers=auth_headers)
    assert owner.status_code == 200
    assert owner.json()["visibility"] == "private"


async def test_stale_repopulation_cannot_resurrect_deleted_paste(client, app, auth_headers) -> None:
    created = await create_paste(client, auth_headers, visibility="public")
    pid = created["public_id"]
    stale_payload = (await client.get(f"/api/v1/pastes/{pid}")).json()

    assert (await client.delete(f"/api/v1/pastes/{pid}", headers=auth_headers)).status_code == 204
    await app.state.redis.set(f"paste:{pid}", json.dumps(stale_payload), ex=300)

    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 404


async def test_db_clock_authoritative_over_cached_payload(
    client, app, auth_headers, session
) -> None:
    """Cached payload claims a future expiry, but the DB says expired -> 404.

    Simulates app/DB clock skew: the cache-hit decision must use the DB clock.
    """
    from sqlalchemy import text

    created = await create_paste(client, auth_headers, expires_in="10m")
    pid = created["public_id"]
    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 200
    cached = json.loads(await app.state.redis.get(f"paste:{pid}"))
    assert cached["expires_at"] is not None  # payload still claims a future expiry

    await session.execute(
        text("UPDATE pastes SET expires_at = now() - interval '1 hour' WHERE public_id = :pid"),
        {"pid": pid},
    )
    await session.commit()

    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 404
