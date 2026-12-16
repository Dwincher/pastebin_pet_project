from datetime import UTC, datetime, timedelta

from pastebin.pastes.cache import cache_ttl_seconds

NOW = datetime(2026, 12, 16, 12, 0, 0, tzinfo=UTC)


def test_no_expiry_uses_base_ttl() -> None:
    assert cache_ttl_seconds(None, NOW, base_ttl=300, jitter=0) == 300


def test_ttl_capped_by_remaining_lifetime() -> None:
    expires = NOW + timedelta(seconds=42)
    assert cache_ttl_seconds(expires, NOW, base_ttl=300, jitter=0) == 42


def test_expired_paste_not_cached() -> None:
    assert cache_ttl_seconds(NOW - timedelta(seconds=1), NOW, base_ttl=300, jitter=0) == 0
    assert cache_ttl_seconds(NOW, NOW, base_ttl=300, jitter=0) == 0


def test_jitter_within_bounds() -> None:
    for _ in range(50):
        ttl = cache_ttl_seconds(None, NOW, base_ttl=300, jitter=30)
        assert 300 <= ttl <= 330


def test_jitter_never_exceeds_remaining_lifetime() -> None:
    expires = NOW + timedelta(seconds=42)
    for _ in range(50):
        assert cache_ttl_seconds(expires, NOW, base_ttl=300, jitter=30) <= 42
