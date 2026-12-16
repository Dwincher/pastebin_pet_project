from sqlalchemy.exc import OperationalError

from tests.helpers import BrokenRedis


class BrokenSessionFactory:
    def __call__(self):
        return self

    async def __aenter__(self):
        raise OperationalError("SELECT 1", {}, Exception("connection refused"))

    async def __aexit__(self, *args):
        return False


async def test_health_ok(client) -> None:
    response = await client.get("/api/v1/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["checks"] == {"postgres": "ok", "redis": "ok"}
    assert body["degraded"] is False


async def test_health_degraded_when_redis_down(client, app, monkeypatch) -> None:
    monkeypatch.setattr(app.state, "redis", BrokenRedis())
    response = await client.get("/api/v1/health")
    assert response.status_code == 200
    body = response.json()
    assert body["degraded"] is True
    assert body["checks"]["redis"] == "unavailable"


async def test_health_503_when_db_down(client, app, monkeypatch) -> None:
    monkeypatch.setattr(app.state, "session_factory", BrokenSessionFactory())
    response = await client.get("/api/v1/health")
    assert response.status_code == 503
    assert response.json()["status"] == "unavailable"
