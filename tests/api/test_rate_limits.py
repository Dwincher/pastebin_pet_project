from redis.exceptions import RedisError

from tests.helpers import create_paste


async def test_login_rate_limit(client) -> None:
    await client.post(
        "/api/v1/auth/register", json={"email": "rl@example.com", "password": "password123"}
    )
    payload = {"email": "rl@example.com", "password": "wrongpass1"}
    for _ in range(10):
        assert (await client.post("/api/v1/auth/login", json=payload)).status_code == 401
    response = await client.post("/api/v1/auth/login", json=payload)
    assert response.status_code == 429
    assert response.json()["error"]["code"] == "rate_limited"
    assert 1 <= int(response.headers["Retry-After"]) <= 60


async def test_register_rate_limit(client) -> None:
    for i in range(5):
        response = await client.post(
            "/api/v1/auth/register",
            json={"email": f"rl{i}@example.com", "password": "password123"},
        )
        assert response.status_code == 201
    response = await client.post(
        "/api/v1/auth/register",
        json={"email": "rl-extra@example.com", "password": "password123"},
    )
    assert response.status_code == 429


async def test_create_rate_limit(client, auth_headers) -> None:
    for _ in range(30):
        await create_paste(client, auth_headers)
    response = await client.post(
        "/api/v1/pastes", json={"content": "one too many"}, headers=auth_headers
    )
    assert response.status_code == 429


async def test_read_rate_limit(client, auth_headers) -> None:
    created = await create_paste(client, auth_headers)
    pid = created["public_id"]
    for _ in range(120):
        assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 200
    assert (await client.get(f"/api/v1/pastes/{pid}")).status_code == 429


async def test_public_listing_rate_limited(client) -> None:
    for _ in range(120):
        assert (await client.get("/api/v1/pastes")).status_code == 200
    assert (await client.get("/api/v1/pastes")).status_code == 429


async def test_write_rate_limit_patch(client, auth_headers) -> None:
    created = await create_paste(client, auth_headers)
    pid = created["public_id"]
    for _ in range(60):
        assert (
            await client.patch(f"/api/v1/pastes/{pid}", json={"title": "x"}, headers=auth_headers)
        ).status_code == 200
    response = await client.patch(
        f"/api/v1/pastes/{pid}", json={"title": "x"}, headers=auth_headers
    )
    assert response.status_code == 429
    assert response.json()["error"]["code"] == "rate_limited"
    assert 1 <= int(response.headers["Retry-After"]) <= 60


async def test_write_rate_limit_shared_bucket_with_delete(client, auth_headers) -> None:
    created = await create_paste(client, auth_headers)
    pid = created["public_id"]
    for _ in range(60):
        assert (
            await client.patch(f"/api/v1/pastes/{pid}", json={"title": "x"}, headers=auth_headers)
        ).status_code == 200
    assert (await client.delete(f"/api/v1/pastes/{pid}", headers=auth_headers)).status_code == 429


async def test_delete_within_write_limit(client, auth_headers) -> None:
    created = await create_paste(client, auth_headers)
    assert (
        await client.delete(f"/api/v1/pastes/{created['public_id']}", headers=auth_headers)
    ).status_code == 204


async def test_rate_limit_fails_open_on_redis_outage(client, app, monkeypatch) -> None:
    class BrokenScript:
        async def __call__(self, keys, args):
            raise RedisError("connection lost")

    monkeypatch.setattr(app.state.rate_limiter, "_script", BrokenScript())
    response = await client.post(
        "/api/v1/auth/register", json={"email": "fo@example.com", "password": "password123"}
    )
    assert response.status_code == 201
    response = await client.post(
        "/api/v1/auth/login", json={"email": "fo@example.com", "password": "password123"}
    )
    assert response.status_code == 200
