import os
from urllib.parse import urlsplit


def _private_service_url(value, *, environment, default, hosts, port, service):
    value = value or os.getenv(environment, default)
    parsed = urlsplit(value)
    if (
        parsed.scheme != "http"
        or parsed.hostname not in hosts
        or parsed.port != port
        or parsed.path not in {"", "/"}
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError(f"The {service} service must use its local private endpoint")
    return value.rstrip("/")


def triage_url(value: str | None = None) -> str:
    return _private_service_url(
        value,
        environment="TRIAGE_SERVICE_URL",
        default="http://127.0.0.1:8000",
        hosts={"localhost", "127.0.0.1", "::1", "triage"},
        port=8000,
        service="triage",
    )


def resolver_url(value: str | None = None) -> str:
    return _private_service_url(
        value,
        environment="RESOLUTION_SERVICE_URL",
        default="http://127.0.0.1:8001",
        hosts={"localhost", "127.0.0.1", "::1", "resolver"},
        port=8001,
        service="resolution",
    )
