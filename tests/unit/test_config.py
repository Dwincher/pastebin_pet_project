import pytest
from pydantic import ValidationError

from pastebin.core.config import Settings


def test_invalid_log_level_rejected() -> None:
    with pytest.raises(ValidationError):
        Settings(log_level="LOUD")


def test_log_level_normalized() -> None:
    assert Settings(log_level="debug").log_level == "DEBUG"
