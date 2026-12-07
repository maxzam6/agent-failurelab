"""Shared credential redaction for model-visible content and diagnostic traces."""

import json
import os
import re
from collections.abc import Callable
from typing import Any
from urllib.parse import unquote, urlsplit

_SECRET_KEY = re.compile(
    r"(^|[_-])(authorization|api[_-]?key|token|password|passwd|secret|credential|cookie)$",
    re.IGNORECASE,
)
_BEARER = re.compile(r"(?i)Bearer\s+[^\s\"']+")
_URL_PASSWORD = re.compile(r"(://[^:/\s]+:)[^@/\s]+(@)")
_INLINE_SECRET = re.compile(
    r"""(?i)(\b(?:api[_-]?key|authorization|password|passwd|secret|token|cookie)["']?\s*[:=]\s*)(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|(?:basic\s+)?[^\s&,;}]+)"""
)
_HEADER_SECRET = re.compile(
    r"(?im)^(\s*(?:authorization|proxy-authorization|cookie|set-cookie)\s*:\s*)[^\r\n]+"
)
_OPENAI_STYLE_KEY = re.compile(r"\bsk-[A-Za-z0-9_-]{12,}\b")
MASK = "[REDACTED]"


def _sensitive_key(key: str) -> bool:
    return bool(_SECRET_KEY.search(key)) or key.lower() in {
        "accesstoken",
        "refreshtoken",
        "clientsecret",
        "set-cookie",
        "pwd",
    }


def configured_secrets() -> tuple[str, ...]:
    secrets = [
        os.getenv(name) or ""
        for name in (
            "OPENAI_API_KEY",
            "REVIEWER_API_KEY",
            "SANDBOX_READ_TOKEN",
            "PGPASSWORD",
        )
    ]
    for name in (
        "DATABASE_URL",
        "RUNTIME_DATABASE_URL",
        "SANDBOX_DATABASE_URL",
        "RUNTIME_TEST_DATABASE_URL",
    ):
        try:
            password = urlsplit(os.getenv(name) or "").password
        except ValueError:
            continue
        if password:
            secrets.extend((password, unquote(password)))
    return tuple(
        sorted(set(filter(None, secrets)), key=lambda value: (-len(value), value))
    )


def _redact_string(
    value: str, secrets: tuple[str, ...], mask: Callable[[str], str] | None
) -> str:
    if mask is not None:
        value = mask(value)
    else:
        for secret in secrets:
            value = value.replace(secret, MASK)
    value = _HEADER_SECRET.sub(r"\1[REDACTED]", value)
    value = _BEARER.sub("Bearer [REDACTED]", value)
    value = _URL_PASSWORD.sub(r"\1[REDACTED]\2", value)
    value = _INLINE_SECRET.sub(r"\1[REDACTED]", value)
    return _OPENAI_STYLE_KEY.sub(MASK, value)


def _redact_object(
    value: dict, secrets: tuple[str, ...], mask: Callable[[str], str] | None
) -> dict:
    entries = []
    for raw_key, item in value.items():
        key = str(raw_key)
        entries.append((key, _redact_string(key, secrets, mask), item))
    unchanged = {key for key, safe, _ in entries if key == safe}
    masked = {key for key, safe, _ in entries if key != safe}
    # Keep existing fields and every sanitized name available to their original
    # entries. Generated names must also avoid recreating a masked original key.
    reserved = {name for key, safe, _ in entries for name in (key, safe)}
    result = {}
    suffix = 2
    for key, safe, item in entries:
        if safe in result or safe in masked or (safe != key and safe in unchanged):
            while f"{MASK}#{suffix}" in reserved:
                suffix += 1
            safe = f"{MASK}#{suffix}"
            suffix += 1
        result[safe] = (
            MASK if _sensitive_key(key) else redact_v2(item, secrets, mask=mask)
        )
    return result


def _redact(
    value: Any,
    secrets: tuple[str, ...],
    *,
    mask: Callable[[str], str] | None,
    dynamic_keys: bool,
) -> Any:
    recurse = redact_v2 if dynamic_keys else redact_v1
    if isinstance(value, dict):
        if dynamic_keys:
            return _redact_object(value, secrets, mask)
        return {
            str(key): MASK
            if _sensitive_key(str(key))
            else recurse(item, secrets, mask=mask)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [recurse(item, secrets, mask=mask) for item in value]
    if isinstance(value, str):
        if value.lstrip().startswith(("{", "[")):
            try:
                decoded = json.loads(value)
            except ValueError:
                pass
            else:
                safe = recurse(decoded, secrets, mask=mask)
                if safe != decoded:
                    return json.dumps(safe, ensure_ascii=False)
                return value
        return _redact_string(value, secrets, mask)
    return value


def redact_v1(
    value: Any, secrets: tuple[str, ...], *, mask: Callable[[str], str] | None = None
) -> Any:
    """Historical Receipt traversal. Object keys are not mask positions."""
    return _redact(value, secrets, mask=mask, dynamic_keys=False)


def redact_v2(
    value: Any, secrets: tuple[str, ...], *, mask: Callable[[str], str] | None = None
) -> Any:
    """Mask object keys in input order before visiting the values."""
    return _redact(value, secrets, mask=mask, dynamic_keys=True)


redact = redact_v2
