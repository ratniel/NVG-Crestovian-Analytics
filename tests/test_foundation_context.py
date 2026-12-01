from datetime import datetime, timezone

import pytest

from app.agents.context import (
    EvidenceItem,
    AssessmentIdentity,
    InvestigationIdentity,
    StoredAssessment,
    build_initial_context,
    register_context_evidence,
    register_initial_evidence,
)


def test_resolution_context_removes_nested_triage_conclusions_and_credentials():
    identity = InvestigationIdentity(
        incident_id="incident-1",
        investigation_id="investigation-2",
        request_id="request-2",
        agent="resolve",
    )
    context = build_initial_context(
        identity=identity,
        target={"pipeline_id": "pl_web_analytics", "dag_id": "web_analytics"},
        configuration={
            "web_analytics_user_column": {"exists": True, "value": "user_id", "token": "hidden"},
            "database_password": "hidden",
        },
        previous_resolution={
            "triage_output": {"action": "skip", "reasoning": "secret conclusion", "cause": "secret cause"},
            "plan": {"metadata": {"triage_result": "secret result"}, "status": "rejected", "operation_results": [{"status": "no_change"}]},
        },
        remaining_requests=5,
    )

    serialized = context.model_dump(mode="json")
    assert "triage" not in serialized["previous_resolution"]
    assert "secret conclusion" not in str(serialized)
    assert "secret result" not in str(serialized)
    assert "token" not in serialized["configuration"]["web_analytics_user_column"]
    assert serialized["configuration"]["web_analytics_user_column"]["value"] == "user_id"


def test_resolution_configuration_marks_missing_read_unavailable():
    identity = InvestigationIdentity(
        incident_id="incident-1", investigation_id="investigation-2", agent="resolve"
    )
    context = build_initial_context(
        identity=identity,
        target={"pipeline_id": "pl_web_analytics"},
        configuration=None,
        remaining_requests=5,
    )

    class EvidenceRecorder:
        def __init__(self):
            self.items = []

        def register_evidence(self, investigation_id, evidence):
            self.items.append(evidence)

    recorder = EvidenceRecorder()
    register_context_evidence(recorder, context)
    setting = context.configuration["web_analytics_user_column"]
    evidence = next(item for item in recorder.items if item.reference == "context:configuration")
    assert setting["available"] is False
    assert evidence.available is False
    assert evidence.data["web_analytics_user_column"]["available"] is False


def test_resolution_configuration_distinguishes_verified_absence_and_irrelevant_targets():
    identity = InvestigationIdentity(
        incident_id="incident-1", investigation_id="investigation-2", agent="resolve"
    )
    absent = build_initial_context(
        identity=identity,
        target={"dag_id": "web_analytics"},
        configuration={"key": "web_analytics_user_column", "exists": False, "value": None},
        remaining_requests=5,
    )
    setting = absent.configuration["web_analytics_user_column"]
    assert setting["available"] is True
    assert setting["exists"] is False
    assert setting["effective_value"] == "user_uuid"

    unrelated = build_initial_context(
        identity=identity,
        target={"dag_id": "orders"},
        configuration={"key": "web_analytics_user_column", "exists": False, "value": None},
        remaining_requests=5,
    )
    assert unrelated.configuration == {}


def test_initial_evidence_records_source_time_and_unavailability():
    observed_at = datetime(2026, 12, 1, tzinfo=timezone.utc)
    evidence = register_initial_evidence(
        reference="airflow:task-state",
        source="airflow.read_task_state",
        data={"state": "failed"},
        observed_at=observed_at,
    )
    assert evidence.observed_at == observed_at
    assert evidence.available is True

    with pytest.raises(ValueError, match="sanitized error"):
        EvidenceItem(
            reference="history:unavailable",
            source="history.read",
            available=False,
            authority="verified",
        )


def test_context_limits_prior_history_to_seven_records():
    identity = InvestigationIdentity(
        incident_id="incident-1", investigation_id="investigation-1", agent="triage"
    )
    context = build_initial_context(
        identity=identity,
        remaining_requests=3,
        prior_run_history=[{"run": index} for index in range(10)],
    )
    assert context.prior_run_history == [{"run": index} for index in range(7)]


def test_context_marks_bounded_sources_and_evidence():
    identity = InvestigationIdentity(
        incident_id="incident-1", investigation_id="investigation-1", agent="triage"
    )
    context = build_initial_context(
        identity=identity,
        remaining_requests=3,
        original_observation={"error_message": "x" * 5000},
        evidence=[
            register_initial_evidence(
                reference="logs:task",
                source="airflow.read_logs",
                data={"lines": ["x" * 7000]},
            )
        ],
    )
    assert "original_observation" in context.truncated_sections
    assert context.original_observation["error_message"].endswith("[truncated]")
    assert context.evidence[0].truncated is True
    assert "excerpt" in context.evidence[0].data


def test_initial_sections_receive_stable_citation_references():
    identity = InvestigationIdentity(
        incident_id="incident-1", investigation_id="investigation-1", agent="triage"
    )
    context = build_initial_context(
        identity=identity,
        target={"dag_id": "orders", "run_id": "run-1"},
        catalog={"pipeline_id": "pl_orders", "owner": "data"},
        original_observation={"error_message": "timeout"},
        remaining_requests=3,
    )

    class EvidenceRecorder:
        def __init__(self):
            self.items = []

        def register_evidence(self, investigation_id, evidence):
            self.items.append((investigation_id, evidence))

    recorder = EvidenceRecorder()
    references = register_context_evidence(recorder, context)
    assert "context:catalog" in references
    assert "context:original_observation" in references
    assert recorder.items[1][1].reference == "context:catalog"
    assert recorder.items[3][1].available is False
    empty_history_context = build_initial_context(
        identity=identity,
        remaining_requests=3,
        attempt_history=[],
    )
    empty_history_recorder = EvidenceRecorder()
    register_context_evidence(empty_history_recorder, empty_history_context)
    assert empty_history_recorder.items[3][1].available is True


def test_stored_assessment_enforces_agent_specific_reasoning_limits():
    identity = AssessmentIdentity(
        assessment_id="assessment-1",
        incident_id="incident-1",
        investigation_id="investigation-1",
        call_id="call-1",
    )
    StoredAssessment(
        identity=identity,
        agent="triage",
        target={"dag_id": "orders"},
        investigation_status="completed",
        action="escalate",
        reasoning="The task is still failing after all retries.",
        confidence="high",
    )
    with pytest.raises(ValueError, match="12 words"):
        StoredAssessment(
            identity=identity,
            agent="triage",
            target={"dag_id": "orders"},
            investigation_status="completed",
            action="escalate",
            reasoning="The task failed after all retries and the current state remains unavailable to the investigator.",
            confidence="low",
        )


def test_shared_reasoning_validator_accepts_question_and_exclamation_endings():
    from app.agents.context import validate_assessment_reasoning

    validate_assessment_reasoning("The task failed! Logs are missing?", "triage")

    with pytest.raises(ValueError, match="sentence limit"):
        validate_assessment_reasoning("One. Two? Three! Four.", "triage")


def test_live_assessment_boundary_uses_shared_reasoning_validator():
    from app.agents.runtime import AgentSession

    session = AgentSession.__new__(AgentSession)
    session.step = lambda *_args: None
    session.agent = "triage"
    session.evidence = {"event:1": {"available": True}}
    session.clean = lambda value: value
    session.activity = lambda *_args, **_kwargs: None
    with pytest.raises(ValueError, match="12 words"):
        session.finish(
            action="escalate",
            reasoning="This sentence has more than twelve words because it adds several extra words beyond the strict limit.",
            confidence="low",
            evidence_refs=["event:1"],
            missing_evidence=[],
        )
