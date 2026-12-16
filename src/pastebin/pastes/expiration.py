from datetime import datetime, timedelta

POLICY_SECONDS: dict[str, int | None] = {
    "10m": 600,
    "1h": 3600,
    "1d": 86_400,
    "1w": 604_800,
    "never": None,
}


def compute_expires_at(policy: str, now: datetime) -> datetime | None:
    seconds = POLICY_SECONDS[policy]
    if seconds is None:
        return None
    return now + timedelta(seconds=seconds)


def is_expired(expires_at: datetime | None, now: datetime) -> bool:
    return expires_at is not None and expires_at <= now
