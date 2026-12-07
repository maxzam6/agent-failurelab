"""Dynamic keys use the same string redaction as values."""

import json

import pytest

from runtime.redaction import MASK, redact


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        ("sk-fixture-example-123456", MASK),
        ("fixture configured credential", MASK),
        ("Bearer fixture-bearer-value", f"Bearer {MASK}"),
        (
            "postgresql://example:fixture-password@localhost/test",
            f"postgresql://example:{MASK}@localhost/test",
        ),
        ("password=fixture-inline", f"password={MASK}"),
        ("Cookie: fixture-cookie; Path=/", f"Cookie: {MASK}"),
    ],
)
def test_dynamic_key_uses_string_rules(key, expected):
    assert redact({key: {"status": "active"}}, ("fixture configured credential",)) == {
        expected: {"status": "active"}
    }


def test_sensitive_field_value_is_checked_using_original_key():
    assert redact({"Bearer fixture-authorization": {"status": "active"}}, ()) == {
        f"Bearer {MASK}": MASK
    }


def test_nested_and_encoded_keys_preserve_fields_and_colliding_values():
    nested = {
        "fixture-key-one": 1,
        "fixture-key-two": 2,
        MASK: "existing",
        f"{MASK}#2": "existing suffix",
        f"{MASK}#3": 3,
        "api_key": "fixture-value",
        "username": "max",
    }
    secrets = ("fixture-key-one", "fixture-key-two", f"{MASK}#3")
    expected = {
        f"{MASK}#4": 1,
        f"{MASK}#5": 2,
        MASK: "existing",
        f"{MASK}#2": "existing suffix",
        f"{MASK}#6": 3,
        "api_key": MASK,
        "username": "max",
    }
    safe = redact({"outer": [{"inner": nested}, json.dumps(nested)]}, secrets)
    assert safe["outer"][0]["inner"] == expected
    assert json.loads(safe["outer"][1]) == expected
