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


def redact_v1(
    value: Any,
    secrets: tuple[str, ...],
    *,
    mask: Callable[[str], str] | None = None,
) -> Any:
    if isinstance(value, dict):
        return {
            str(key): "[REDACTED]"
            if _sensitive_key(str(key))
            else redact_v1(item, secrets, mask=mask)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [redact_v1(item, secrets, mask=mask) for item in value]
    if isinstance(value, str):
        if value.lstrip().startswith(("{", "[")):
            try:
                decoded = json.loads(value)
            except ValueError:
                pass
            else:
                safe = redact_v1(decoded, secrets, mask=mask)
                if safe != decoded:
                    return json.dumps(safe, ensure_ascii=False)
                return value
        if mask is not None:
            value = mask(value)
        else:
            for secret in secrets:
                value = value.replace(secret, "[REDACTED]")
        value = _HEADER_SECRET.sub(r"\1[REDACTED]", value)
        value = _BEARER.sub("Bearer [REDACTED]", value)
        value = _URL_PASSWORD.sub(r"\1[REDACTED]\2", value)
        value = _INLINE_SECRET.sub(r"\1[REDACTED]", value)
        return _OPENAI_STYLE_KEY.sub("[REDACTED]", value)
    return value


# Runtime projection V1 retains redact_v1 if the general policy evolves.
redact = redact_v1
