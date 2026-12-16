import pytest
from pydantic import ValidationError

from pastebin.pastes.schemas import CONTENT_MAX_BYTES, PasteCreate, PasteUpdate


def test_content_at_byte_limit_ok() -> None:
    PasteCreate(content="x" * CONTENT_MAX_BYTES)


def test_content_over_byte_limit_rejected() -> None:
    with pytest.raises(ValidationError):
        PasteCreate(content="x" * (CONTENT_MAX_BYTES + 1))


def test_multibyte_content_counted_in_bytes() -> None:
    # 262144 two-byte chars = 524288 bytes exactly.
    PasteCreate(content="я" * (CONTENT_MAX_BYTES // 2))
    with pytest.raises(ValidationError):
        PasteCreate(content="я" * (CONTENT_MAX_BYTES // 2 + 1))


def test_empty_content_rejected() -> None:
    with pytest.raises(ValidationError):
        PasteCreate(content="")


def test_nul_rejected_in_content_and_title() -> None:
    with pytest.raises(ValidationError):
        PasteCreate(content="bad\x00byte")
    with pytest.raises(ValidationError):
        PasteCreate(content="ok", title="bad\x00title")
    with pytest.raises(ValidationError):
        PasteUpdate(content="bad\x00byte")
    with pytest.raises(ValidationError):
        PasteUpdate(title="bad\x00title")


def test_private_visibility_allowed() -> None:
    paste = PasteCreate(content="x", visibility="private")
    assert paste.visibility == "private"


def test_invalid_language_rejected() -> None:
    with pytest.raises(ValidationError):
        PasteCreate(content="x", language="Python!")
    PasteCreate(content="x", language="c++")
    PasteCreate(content="x", language="objective-c")


def test_invalid_expires_in_rejected() -> None:
    with pytest.raises(ValidationError):
        PasteCreate(content="x", expires_in="2h")


def test_empty_patch_rejected() -> None:
    with pytest.raises(ValidationError):
        PasteUpdate()


def test_patch_explicit_nulls_rejected() -> None:
    with pytest.raises(ValidationError):
        PasteUpdate(content=None)
    with pytest.raises(ValidationError):
        PasteUpdate(visibility=None)
    with pytest.raises(ValidationError):
        PasteUpdate(expires_in=None)


def test_patch_language_null_clears() -> None:
    update = PasteUpdate(language=None)
    assert update.model_dump(exclude_unset=True) == {"language": None}
