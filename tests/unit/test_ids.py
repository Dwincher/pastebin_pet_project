import string

from pastebin.pastes.ids import generate_public_id

ALPHABET = set(string.ascii_letters + string.digits)


def test_length_and_alphabet() -> None:
    for _ in range(100):
        pid = generate_public_id()
        assert len(pid) == 8
        assert set(pid) <= ALPHABET


def test_custom_length() -> None:
    assert len(generate_public_id(12)) == 12


def test_no_duplicates_in_sample() -> None:
    ids = {generate_public_id() for _ in range(5000)}
    assert len(ids) == 5000
