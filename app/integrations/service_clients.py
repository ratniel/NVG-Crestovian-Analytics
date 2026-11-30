import os
from urllib.parse import urlsplit


def resolver_url(value: str | None = None) -> str:
    value = value or os.getenv("RESOLUTION_SERVICE_URL", "http://127.0.0.1:8001")
    parsed = urlsplit(value)
    allowed_hosts = {"localhost", "127.0.0.1", "::1", "resolver"}
    if (
        parsed.scheme != "http"
        or parsed.hostname not in allowed_hosts
        or parsed.port != 8001
        or parsed.path not in {"", "/"}
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("The resolution service must use the local private resolver endpoint")
    return value.rstrip("/")
