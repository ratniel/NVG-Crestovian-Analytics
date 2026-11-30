import os
from dataclasses import dataclass
from decimal import Decimal


TRIAGE_REQUEST_LIMIT = 3
RESOLUTION_REQUEST_LIMIT = 5
TRIAGE_READ_LIMIT = TRIAGE_REQUEST_LIMIT - 1
RESOLUTION_READ_LIMIT = RESOLUTION_REQUEST_LIMIT - 1
DAILY_MODEL_BUDGET_USD = Decimal("3.00")
CONTEXT_SOURCE_CHAR_LIMIT = 4000
CONTEXT_EVIDENCE_CHAR_LIMIT = 6000
MODEL_INPUT_BYTE_LIMIT = 24000
MODEL_OUTPUT_TOKEN_LIMIT = 2048


def request_limit_for(agent: str) -> int:
    if agent == "triage":
        return TRIAGE_REQUEST_LIMIT
    if agent == "resolve":
        return RESOLUTION_REQUEST_LIMIT
    raise ValueError("Unknown investigation agent")


def evidence_read_limit_for(agent: str) -> int:
    if agent == "triage":
        return TRIAGE_READ_LIMIT
    if agent == "resolve":
        return RESOLUTION_READ_LIMIT
    raise ValueError("Unknown investigation agent")


@dataclass(frozen=True)
class Settings:
    database_url: str = "postgresql://airflow:airflow@localhost:5432/airflow"
    database_schema: str = "pipeline_app"
    daily_budget: Decimal = DAILY_MODEL_BUDGET_USD
    dashboard_poll_interval_ms: int = 2000
    investigation_timeout: int = 120

    @classmethod
    def from_env(cls):
        settings = cls(
            database_url=os.getenv("DATABASE_URL", cls.database_url),
            database_schema=os.getenv("DATABASE_SCHEMA", cls.database_schema),
            daily_budget=Decimal(os.getenv("DAILY_MODEL_BUDGET_USD", str(DAILY_MODEL_BUDGET_USD))),
            dashboard_poll_interval_ms=int(os.getenv("DASHBOARD_POLL_INTERVAL_MS", "2000")),
            investigation_timeout=int(os.getenv("INVESTIGATION_TIMEOUT", "120")),
        )
        if not settings.daily_budget.is_finite() or settings.daily_budget < 0:
            raise ValueError("DAILY_MODEL_BUDGET_USD must be a finite nonnegative amount")
        if not 2000 <= settings.dashboard_poll_interval_ms <= 3600000:
            raise ValueError("DASHBOARD_POLL_INTERVAL_MS must be between 2000 and 3600000")
        return settings
