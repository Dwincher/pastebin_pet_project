from datetime import UTC, datetime, timedelta

from pastebin.pastes.expiration import POLICY_SECONDS, compute_expires_at, is_expired

NOW = datetime(2026, 12, 16, 12, 0, 0, tzinfo=UTC)


def test_policy_seconds_mapping() -> None:
    assert POLICY_SECONDS == {"10m": 600, "1h": 3600, "1d": 86400, "1w": 604800, "never": None}


def test_compute_expires_at() -> None:
    assert compute_expires_at("10m", NOW) == NOW + timedelta(minutes=10)
    assert compute_expires_at("1w", NOW) == NOW + timedelta(weeks=1)
    assert compute_expires_at("never", NOW) is None


def test_is_expired_boundary() -> None:
    assert not is_expired(None, NOW)
    assert not is_expired(NOW + timedelta(seconds=1), NOW)
    assert is_expired(NOW, NOW)
    assert is_expired(NOW - timedelta(seconds=1), NOW)
