from pastebin.pastes.access import can_read, can_write
from pastebin.pastes.models import Paste


def make_paste(visibility: str, owner_id: int | None) -> Paste:
    return Paste(public_id="abcd1234", content="x", visibility=visibility, owner_id=owner_id)


def test_public_and_unlisted_readable_by_anyone() -> None:
    for visibility in ("public", "unlisted"):
        paste = make_paste(visibility, owner_id=1)
        assert can_read(paste, viewer_id=None)
        assert can_read(paste, viewer_id=999)
        assert can_read(paste, viewer_id=1)


def test_private_readable_only_by_owner() -> None:
    paste = make_paste("private", owner_id=1)
    assert not can_read(paste, viewer_id=None)
    assert not can_read(paste, viewer_id=2)
    assert can_read(paste, viewer_id=1)


def test_write_requires_ownership() -> None:
    for visibility in ("public", "unlisted", "private"):
        paste = make_paste(visibility, owner_id=1)
        assert not can_write(paste, viewer_id=None)
        assert not can_write(paste, viewer_id=2)
        assert can_write(paste, viewer_id=1)
