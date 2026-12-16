import time

import jwt

from pastebin.core.security import create_access_token
from tests.conftest import TEST_JWT_SECRET


async def test_register_login_me_flow(client) -> None:
    response = await client.post(
        "/api/v1/auth/register",
        json={"email": "Alice@Example.com", "password": "password123"},
    )
    assert response.status_code == 201
    body = response.json()
    assert body["email"] == "alice@example.com"
    assert "password" not in response.text and "password_hash" not in response.text

    response = await client.post(
        "/api/v1/auth/login", json={"email": "alice@example.com", "password": "password123"}
    )
    assert response.status_code == 200
    token = response.json()
    assert token["token_type"] == "bearer"
    assert token["expires_in"] == 1800

    response = await client.get(
        "/api/v1/users/me", headers={"Authorization": f"Bearer {token['access_token']}"}
    )
    assert response.status_code == 200
    assert response.json()["email"] == "alice@example.com"


async def test_duplicate_email_409(client) -> None:
    payload = {"email": "dup@example.com", "password": "password123"}
    assert (await client.post("/api/v1/auth/register", json=payload)).status_code == 201
    response = await client.post("/api/v1/auth/register", json=payload)
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "email_taken"


async def test_wrong_password_and_unknown_email_identical_401(client) -> None:
    await client.post(
        "/api/v1/auth/register", json={"email": "bob@example.com", "password": "password123"}
    )
    wrong = await client.post(
        "/api/v1/auth/login", json={"email": "bob@example.com", "password": "wrongpass1"}
    )
    unknown = await client.post(
        "/api/v1/auth/login", json={"email": "nobody@example.com", "password": "wrongpass1"}
    )
    assert wrong.status_code == unknown.status_code == 401
    assert wrong.json() == unknown.json()
    assert wrong.json()["error"]["code"] == "invalid_credentials"


async def test_registration_validation(client) -> None:
    cases = [
        {"email": "not-an-email", "password": "password123"},
        {"email": "a@b.com", "password": "short"},
        {"email": "a@b.com", "password": "x" * 129},
        {"email": "a@b.com"},
    ]
    for payload in cases:
        response = await client.post("/api/v1/auth/register", json=payload)
        assert response.status_code == 422, payload


async def test_me_requires_token(client) -> None:
    response = await client.get("/api/v1/users/me")
    assert response.status_code == 401
    assert response.headers["WWW-Authenticate"] == "Bearer"


async def test_expired_token_rejected(client, auth_headers) -> None:
    token = create_access_token(1, TEST_JWT_SECRET, ttl_seconds=-10)
    response = await client.get("/api/v1/users/me", headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 401


async def test_tampered_and_foreign_tokens_rejected(client, auth_headers) -> None:
    valid = auth_headers["Authorization"].removeprefix("Bearer ")
    payload = jwt.decode(valid, TEST_JWT_SECRET, algorithms=["HS256"])
    foreign = jwt.encode(payload, "another-secret-another-secret-123456", algorithm="HS256")
    tampered = valid[:-4] + ("AAAA" if not valid.endswith("AAAA") else "BBBB")
    none_alg = jwt.encode(payload, key="", algorithm="none")

    for token in (foreign, tampered, none_alg):
        response = await client.get(
            "/api/v1/users/me", headers={"Authorization": f"Bearer {token}"}
        )
        assert response.status_code == 401, token


async def test_token_for_deleted_user_rejected(client, session, auth_headers) -> None:
    from sqlalchemy import text

    await session.execute(text("DELETE FROM users"))
    await session.commit()
    response = await client.get("/api/v1/users/me", headers=auth_headers)
    assert response.status_code == 401


async def test_token_without_exp_rejected(client) -> None:
    payload = {"sub": "1", "iat": int(time.time())}
    token = jwt.encode(payload, TEST_JWT_SECRET, algorithm="HS256")
    response = await client.get("/api/v1/users/me", headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 401
