import os
import re
from typing import Any

_SECRET_KEY = re.compile(r"(?:^|[_-])(?:password|passwd|secret(?:[_-]?key)?|api[_-]?key|authorization|credentials?|(?:access|refresh|id)[_-]?token|token)$", re.I)
_URL_AUTH = re.compile(r"([a-z][a-z0-9+.-]*://)[^/@\s]+:[^/@\s]+@", re.I)
_ASSIGNMENT = re.compile(r"((?:password|secret|token|api[_-]?key|authorization)\s*[=:]\s*)[^\s,;]+", re.I)
_BEARER = re.compile(r"Bearer\s+[A-Za-z0-9._~+/=-]+", re.I)


def redact(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): "[REDACTED]" if _SECRET_KEY.search(str(key)) else redact(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(item) for item in value]
    if isinstance(value, str):
        for key, secret in os.environ.items():
            if _SECRET_KEY.search(key) and len(secret) >= 6:
                value = value.replace(secret, "[REDACTED]")
        value = _URL_AUTH.sub(r"\1[REDACTED]@", value)
        value = _BEARER.sub("Bearer [REDACTED]", value)
        return _ASSIGNMENT.sub(r"\1[REDACTED]", value)
    return value
