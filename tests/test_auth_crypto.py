import hashlib
import hmac
import os

import pytest

from file_hunter.services.auth import hash_password, verify_password


def test_hash_password_format_and_roundtrip():
    stored = hash_password("s3cret!")
    salt_hex, _hash_hex = stored.split(":")
    assert len(bytes.fromhex(salt_hex)) == 32
    assert verify_password("s3cret!", stored)


def test_hash_password_unique_salts():
    a = hash_password("same")
    b = hash_password("same")
    assert a != b
    assert verify_password("same", a)
    assert verify_password("same", b)


def test_verify_password_wrong_password():
    stored = hash_password("right")
    assert verify_password("wrong", stored) is False
    assert verify_password("", stored) is False
    assert verify_password("RIGHT", stored) is False


def test_verify_password_malformed_stored_hash():
    assert verify_password("x", "") is False
    assert verify_password("x", "no-colon-here") is False


@pytest.mark.xfail(
    strict=True,
    reason="FINDING: non-hex stored hash raises ValueError instead of returning False",
)
def test_verify_password_non_hex_stored_hash():
    assert verify_password("x", "zz:nothex") is False
    assert verify_password("x", "a:b:c") is False  # odd-length hex part


def test_verify_password_constant_expected_hash():
    salt = os.urandom(32)
    h = hashlib.pbkdf2_hmac("sha256", b"pw", salt, 260_000)
    stored = salt.hex() + ":" + h.hex()
    assert verify_password("pw", stored) is True
    assert not verify_password("pq", stored)


def test_pbkdf2_parameters():
    # the stored iteration count must stay at the documented 260k
    stored = hash_password("pw")
    salt_hex, _ = stored.split(":")
    expected = hashlib.pbkdf2_hmac("sha256", b"pw", bytes.fromhex(salt_hex), 260_000)
    _, hash_hex = stored.split(":")
    assert hmac.compare_digest(expected.hex(), hash_hex)
