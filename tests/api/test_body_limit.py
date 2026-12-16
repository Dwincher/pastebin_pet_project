from collections.abc import AsyncIterator


async def test_chunked_body_over_limit_rejected(client) -> None:
    async def chunks() -> AsyncIterator[bytes]:
        yield b'{"content": "'
        yield b"x" * 600_000
        yield b"x" * 600_000
        yield b'"}'

    response = await client.post(
        "/api/v1/pastes",
        content=chunks(),
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 413
    assert response.json()["error"]["code"] == "payload_too_large"


async def test_chunked_body_within_limit_accepted(client, auth_headers) -> None:
    async def chunks() -> AsyncIterator[bytes]:
        yield b'{"content": "'
        yield b"hello chunked"
        yield b'"}'

    response = await client.post(
        "/api/v1/pastes",
        content=chunks(),
        headers={"Content-Type": "application/json", **auth_headers},
    )
    assert response.status_code == 201
    assert response.json()["content"] == "hello chunked"
