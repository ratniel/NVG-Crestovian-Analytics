from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Any, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from app.config import CONTEXT_EVIDENCE_CHAR_LIMIT, CONTEXT_SOURCE_CHAR_LIMIT
from app.observability.redaction import redact


AgentName = Literal["triage", "resolve"]
EvidenceAuthority = Literal["verified", "reported", "derived", "sample"]
AssessmentStatus = Literal["completed", "stopped"]

_TRIAGE_ONLY_KEYS = {
    "triage",
    "triage_assessment",
    "triage_decision",
    "triage_action",
    "triage_reasoning",
    "triage_confidence",
    "triage_cause",
    "triage_selected_action",
    "triage_inferred_cause",
    "selected_action",
}
_SECRET_KEYS = {
    "api_key",
    "authorization",
    "password",
    "secret",
    "token",
    "credentials",
}


class InvestigationIdentity(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    incident_id: str = Field(min_length=1)
    investigation_id: str = Field(min_length=1)
    agent: AgentName
    request_id: str | None = None


class EvidenceItem(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    reference: str = Field(min_length=1)
    source: str = Field(min_length=1)
    observed_at: AwareDatetime | None = None
    available: bool
    authority: EvidenceAuthority
    data: Any = None
    truncated: bool = False
    error: str | None = None

    @model_validator(mode="after")
    def unavailable_evidence_has_error(self):
        if not self.available and not self.error:
            raise ValueError("Unavailable evidence requires a sanitized error")
        return self


class AssessmentIdentity(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    assessment_id: str = Field(min_length=1)
    incident_id: str = Field(min_length=1)
    investigation_id: str = Field(min_length=1)
    call_id: str | None = None


class PreviousResolutionContext(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    assessment: dict[str, Any]
    plan: dict[str, Any]
    operations_attempted: list[dict[str, Any]]
    verification: dict[str, Any]


def build_previous_resolution_context(assessment: Any, plan_read: Any) -> dict[str, Any]:
    """Build bounded facts from one linked plan version and its stored outcomes."""
    if not isinstance(assessment, dict) or not isinstance(plan_read, dict):
        raise ValueError("The stored resolution history is invalid")
    plan = plan_read.get("plan")
    if not isinstance(plan, dict):
        raise ValueError("The selected plan is unavailable")
    identity = assessment.get("identity")
    if not isinstance(identity, dict):
        raise ValueError("The prior assessment identity is unavailable")
    allowed_assessment = {
        "identity": {
            key: identity[key]
            for key in ("assessment_id", "incident_id", "investigation_id", "call_id")
            if key in identity
        },
        "agent": "resolve",
        **{
            key: assessment[key]
            for key in (
                "investigation_status", "action", "reasoning", "confidence", "cause",
                "evidence_refs", "missing_evidence", "investigation_question", "stop_reason",
            )
            if key in assessment
        },
    }
    selected_plan = {
        key: plan[key]
        for key in ("plan_id", "version", "status")
        if key in plan
    }
    selected_plan["operations"] = _remove_keys(plan.get("operations", []), _SECRET_KEYS)
    attempted = [
        {
            key: record[key]
            for key in ("operation_key", "operation_id", "kind", "target", "operation", "status", "submitted_at", "result")
            if key in record
        }
        for record in plan_read.get("operations", [])
        if isinstance(record, dict)
    ]
    verification = plan_read.get("verification")
    verification = verification if isinstance(verification, dict) else {}
    factual = PreviousResolutionContext(
        assessment=allowed_assessment,
        plan=selected_plan,
        operations_attempted=attempted,
        verification={
            "status": verification.get("status", "unknown"),
            "observations": verification.get("observations"),
        },
    )
    return _remove_keys(factual.model_dump(mode="json"), _SECRET_KEYS)


class StoredAssessment(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    identity: AssessmentIdentity
    agent: AgentName
    target: dict[str, Any]
    investigation_status: AssessmentStatus
    action: Literal["retry", "skip", "escalate"]
    reasoning: str = Field(min_length=1)
    confidence: Literal["high", "medium", "low"]
    cause: str | None = None
    evidence_refs: list[str] = Field(default_factory=list)
    missing_evidence: list[str] = Field(default_factory=list)
    investigation_question: str | None = None
    stop_reason: str | None = None

    @model_validator(mode="after")
    def reasoning_is_bounded(self):
        validate_assessment_reasoning(self.reasoning, self.agent)
        return self


def validate_assessment_reasoning(reasoning: str, agent: AgentName) -> None:
    """Enforce the same short reasoning limit for stored and live assessments."""
    sentences = [part.strip() for part in re.split(r"[.!?]+", reasoning) if part.strip()]
    sentence_limit = 3 if agent == "triage" else 5
    if len(sentences) > sentence_limit:
        raise ValueError("Assessment reasoning exceeds its sentence limit")
    if any(len(sentence.split()) > 12 for sentence in sentences):
        raise ValueError("Assessment reasoning sentence exceeds 12 words")


class InvestigationContext(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    identity: InvestigationIdentity
    target: dict[str, Any] | None = None
    catalog: dict[str, Any] | None = None
    original_observation: dict[str, Any] | None = None
    attempt_history: list[dict[str, Any]] | None = None
    prior_run_history: list[dict[str, Any]] | None = Field(default=None, max_length=7)
    fresh_state: dict[str, Any] | None = None
    remaining_requests: int = Field(ge=0)
    evidence_refs: dict[str, str] = Field(default_factory=dict)
    truncated_sections: list[str] = Field(default_factory=list)
    evidence: list[EvidenceItem] = Field(default_factory=list)
    investigation_question: str | None = None
    configuration: dict[str, Any] = Field(default_factory=dict)
    gathered_facts: list[EvidenceItem] = Field(default_factory=list)
    reviewer_feedback: str | None = None
    previous_resolution: dict[str, Any] | None = None

    @model_validator(mode="after")
    def resolution_context_is_independent(self):
        if self.identity.agent == "resolve":
            if _contains_triage_conclusion(self.model_dump(mode="python")):
                raise ValueError("Resolution context contains triage conclusions")
            if not _resolution_configuration_is_allowed(self.target, self.configuration):
                raise ValueError("Resolution context contains configuration outside its allowlist")
        return self


def build_initial_context(
    *,
    identity: InvestigationIdentity,
    target: Any = None,
    catalog: Any = None,
    original_observation: Any = None,
    attempt_history: list[Any] | None = None,
    prior_run_history: list[Any] | None = None,
    fresh_state: Any = None,
    remaining_requests: int,
    evidence: list[EvidenceItem] | None = None,
    investigation_question: str | None = None,
    configuration: Any = None,
    gathered_facts: list[EvidenceItem] | None = None,
    reviewer_feedback: str | None = None,
    previous_resolution: Any = None,
) -> InvestigationContext:
    """Build one factual, bounded context for an investigation."""
    source = {
        "target": target,
        "catalog": catalog,
        "original_observation": original_observation,
        "attempt_history": attempt_history,
        "prior_run_history": None if prior_run_history is None else prior_run_history[:7],
        "fresh_state": fresh_state,
        "remaining_requests": remaining_requests,
        "evidence": evidence or [],
        "investigation_question": investigation_question,
        "configuration": _initial_configuration(target, configuration),
        "gathered_facts": gathered_facts or [],
        "reviewer_feedback": reviewer_feedback,
        "previous_resolution": previous_resolution,
    }
    if identity.agent == "resolve":
        source = _filter_resolution_context(source)
    plain_source = redact({key: _plain(value) for key, value in source.items()})
    truncated_sections = []
    for section in (
        "catalog",
        "original_observation",
        "attempt_history",
        "prior_run_history",
        "fresh_state",
        "configuration",
        "investigation_question",
        "reviewer_feedback",
        "previous_resolution",
    ):
        plain_source[section], truncated = _truncate_strings(
            plain_source[section], CONTEXT_SOURCE_CHAR_LIMIT
        )
        if truncated:
            truncated_sections.append(section)
    plain_source["evidence"], evidence_truncated = _bound_evidence_list(
        plain_source["evidence"]
    )
    plain_source["gathered_facts"], facts_truncated = _bound_evidence_list(
        plain_source["gathered_facts"]
    )
    if evidence_truncated:
        truncated_sections.append("evidence")
    if facts_truncated:
        truncated_sections.append("gathered_facts")
    plain_source["truncated_sections"] = truncated_sections
    plain_source["evidence_refs"] = {
        section: "context:" + section
        for section in _INITIAL_EVIDENCE_SECTIONS
    }
    return InvestigationContext.model_validate({"identity": identity, **plain_source})


def register_initial_evidence(
    *,
    reference: str,
    source: str,
    data: Any = None,
    observed_at: datetime | None = None,
    available: bool = True,
    authority: EvidenceAuthority = "verified",
    truncated: bool = False,
    error: str | None = None,
) -> EvidenceItem:
    """Create a citable evidence record for facts supplied before model use."""
    return EvidenceItem(
        reference=reference,
        source=source,
        data=data,
        observed_at=observed_at,
        available=available,
        authority=authority,
        truncated=truncated,
        error=error,
    )


_INITIAL_EVIDENCE_SECTIONS = {
    "target": ("selected-target", "verified"),
    "catalog": ("trusted-catalog", "verified"),
    "original_observation": ("captured-event", "reported"),
    "attempt_history": ("captured-attempt-history", "reported"),
    "prior_run_history": ("pipeline-run-history", "sample"),
    "fresh_state": ("airflow-current-state", "verified"),
    "investigation_question": ("triage-investigation-question", "reported"),
    "configuration": ("allowlisted-configuration", "verified"),
    "reviewer_feedback": ("reviewer-feedback", "reported"),
    "previous_resolution": ("stored-resolution-record", "verified"),
}


def _initial_configuration(target: Any, configuration: Any) -> dict[str, Any]:
    if _is_web_analytics_target(target) and configuration is None:
        return {"web_analytics_user_column": {"available": False, "error": "The configuration read failed."}}
    return configuration if isinstance(configuration, dict) else {}


def register_context_evidence(investigation_store, context: InvestigationContext) -> list[str]:
    """Persist each supplied context section under a stable citation reference."""
    registered = []
    for section, (source, authority) in _INITIAL_EVIDENCE_SECTIONS.items():
        data = getattr(context, section)
        unavailable_configuration = (
            section == "configuration"
            and isinstance(data, dict)
            and isinstance(data.get("web_analytics_user_column"), dict)
            and data["web_analytics_user_column"].get("available") is False
        )
        available = data is not None and not unavailable_configuration
        if section == "prior_run_history" and _has_sample_provenance(data):
            authority = "sample"
        elif section == "prior_run_history":
            authority = "reported"
        item = EvidenceItem(
            reference=context.evidence_refs[section],
            source=source,
            observed_at=_section_time(data),
            available=available,
            authority=authority,
            data=data,
            truncated=section in context.truncated_sections,
            error=(
                "The configuration read failed."
                if unavailable_configuration
                else None if available else "The initial context did not contain this evidence."
            ),
        )
        investigation_store.register_evidence(context.identity.investigation_id, item)
        registered.append(item.reference)
    for item in [*context.evidence, *context.gathered_facts]:
        investigation_store.register_evidence(context.identity.investigation_id, item)
        registered.append(item.reference)
    return registered


def _section_time(data: Any) -> datetime | None:
    if not isinstance(data, dict):
        return None
    for field in ("observed_at", "timestamp", "completed_at"):
        value = data.get(field)
        if isinstance(value, datetime) and value.tzinfo is not None:
            return value
        if isinstance(value, str):
            try:
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            except ValueError:
                continue
            if parsed.tzinfo is not None:
                return parsed
    return None


def _has_sample_provenance(data: Any) -> bool:
    if isinstance(data, dict):
        return data.get("authority") == "sample" or data.get("source") == "sample-data"
    if isinstance(data, list):
        return any(_has_sample_provenance(item) for item in data)
    return False


def _filter_resolution_context(source: dict[str, Any]) -> dict[str, Any]:
    allowed = {
        "target",
        "catalog",
        "original_observation",
        "attempt_history",
        "prior_run_history",
        "fresh_state",
        "remaining_requests",
        "evidence",
        "investigation_question",
        "configuration",
        "gathered_facts",
        "reviewer_feedback",
        "previous_resolution",
    }
    filtered = {key: value for key, value in source.items() if key in allowed}
    filtered = _remove_keys(filtered, _SECRET_KEYS)
    filtered = _remove_keys(filtered, _TRIAGE_ONLY_KEYS)
    filtered["configuration"] = _allowlisted_configuration(
        filtered.get("target"), filtered.get("configuration")
    )
    return filtered


def _allowlisted_configuration(target: Any, configuration: Any) -> dict[str, Any]:
    if not _is_web_analytics_target(target):
        return {}
    if not isinstance(configuration, dict):
        return {"web_analytics_user_column": {"available": False, "error": "The configuration read failed."}}
    setting = configuration.get("web_analytics_user_column")
    if not isinstance(setting, dict) and configuration.get("key") == "web_analytics_user_column":
        setting = configuration
    if not isinstance(setting, dict):
        return {"web_analytics_user_column": {"available": False, "error": "The configuration read failed."}}
    allowed = {key: setting[key] for key in ("key", "exists", "value", "effective_value", "available", "error") if key in setting}
    if allowed.get("available") is False:
        allowed.setdefault("error", "The configuration read failed.")
    else:
        allowed["available"] = True
        if allowed.get("exists") is False:
            allowed.setdefault("effective_value", "user_uuid")
        elif allowed.get("exists") is True:
            allowed.setdefault("effective_value", allowed.get("value"))
    return {"web_analytics_user_column": allowed}


def _is_web_analytics_target(target: Any) -> bool:
    target = _plain(target)
    return isinstance(target, dict) and (
        target.get("pipeline_id") == "pl_web_analytics" or target.get("dag_id") == "web_analytics"
    )


def _resolution_configuration_is_allowed(target: Any, configuration: dict[str, Any]) -> bool:
    return configuration == _allowlisted_configuration(target, configuration)


def _remove_keys(value: Any, excluded: set[str]) -> Any:
    if isinstance(value, dict):
        return {
            key: _remove_keys(item, excluded)
            for key, item in value.items()
            if not _is_excluded_key(key, excluded)
        }
    if isinstance(value, list):
        return [_remove_keys(item, excluded) for item in value]
    return value


def _contains_triage_conclusion(value: Any) -> bool:
    if isinstance(value, dict):
        return any(_is_excluded_key(key, _TRIAGE_ONLY_KEYS) for key in value) or any(
            _contains_triage_conclusion(item) for item in value.values()
        )
    if isinstance(value, list):
        return any(_contains_triage_conclusion(item) for item in value)
    return False


def _is_excluded_key(key: str, excluded: set[str]) -> bool:
    normalized = key.lower()
    if normalized in excluded:
        return True
    if excluded is _TRIAGE_ONLY_KEYS and "triage" in normalized:
        return True
    if excluded is _SECRET_KEYS:
        return any(term in normalized for term in excluded)
    return False


def _plain(value: Any) -> Any:
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json")
    if isinstance(value, dict):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_plain(item) for item in value]
    return value


def _truncate_strings(value: Any, limit: int) -> tuple[Any, bool]:
    if isinstance(value, str) and len(value) > limit:
        return value[:limit] + " [truncated]", True
    if isinstance(value, dict):
        clipped = {}
        was_truncated = False
        for key, item in value.items():
            clipped[key], item_truncated = _truncate_strings(item, limit)
            was_truncated = was_truncated or item_truncated
        return clipped, was_truncated
    if isinstance(value, list):
        clipped = []
        was_truncated = False
        for item in value:
            clipped_item, item_truncated = _truncate_strings(item, limit)
            clipped.append(clipped_item)
            was_truncated = was_truncated or item_truncated
        return clipped, was_truncated
    return value, False


def _bound_evidence_list(items: list[Any]) -> tuple[list[Any], bool]:
    bounded = []
    any_truncated = False
    for item in items:
        if not isinstance(item, dict):
            bounded.append(item)
            continue
        encoded = json.dumps(item.get("data"), ensure_ascii=False, separators=(",", ":"))
        if len(json.dumps(item, ensure_ascii=False, separators=(",", ":"))) <= CONTEXT_EVIDENCE_CHAR_LIMIT:
            bounded.append(item)
            continue
        excerpt = encoded[:2500] + " [truncated]"
        bounded.append({**item, "data": {"excerpt": excerpt}, "truncated": True})
        any_truncated = True
    return bounded, any_truncated
