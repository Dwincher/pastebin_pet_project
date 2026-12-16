from pastebin.pastes.models import Paste


def can_read(paste: Paste, viewer_id: int | None) -> bool:
    if paste.visibility != "private":
        return True
    return viewer_id is not None and viewer_id == paste.owner_id


def can_write(paste: Paste, viewer_id: int | None) -> bool:
    return viewer_id is not None and viewer_id == paste.owner_id
