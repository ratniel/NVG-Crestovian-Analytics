from types import SimpleNamespace

from fastapi.testclient import TestClient

from app.agents.runtime import AgentAssessment
from app.domain.models import ActionTarget, RecoveryPlan
from app.resolve_service import create_app


TARGET = {
    "airflow_instance": "local",
    "dag_id": "crm_sync",
    "run_id": "run-1",
    "task_id": "extract",
    "map_index": -1,
    "observed_try_number": 2,
}


class ResolverWorker:
    def __init__(self):
        self.store = SimpleNamespace(initialize=lambda: None)
        self.incidents = {}
        self.plans = {}
        self.plan_assessments = {}
        self.updates = []
        self.prior_assessment = None
        self.operation_records = {}

    def open_incident(self, target):
        self.incidents["incident-1"] = {
            "incident_id": "incident-1",
            "target": target.model_dump(mode="json"),
            "events": [],
            "activity": [],
        }
        return self.incidents["incident-1"]

    def get_incident(self, incident_id):
        return self.incidents[incident_id]

    def create_plan(self, plan):
        document = plan.model_dump(mode="json")
        self.plans[(plan.plan_id, plan.version)] = document
        return document

    def create_plan_with_assessment(self, plan, assessment_id):
        document = self.create_plan(plan)
        self.plan_assessments[(plan.plan_id, plan.version)] = assessment_id
        return document

    def get_plan(self, plan_id, version=None):
        if version is None:
            version = max((stored_version for stored_id, stored_version in self.plans if stored_id == plan_id), default=None)
        plan = self.plans[(plan_id, version)]
        return {
            "plan": plan,
            "approval": None,
            "assessment_id": self.plan_assessments.get((plan_id, version)),
            "operations": self.operation_records.get((plan_id, version), []),
            "verification": {
                "status": self.incidents.get("incident-1", {}).get("verification_status", "unknown"),
                "observations": self.incidents.get("incident-1", {}).get("output_evidence"),
            },
        }

    def record_activity(self, incident_id, document):
        self.incidents[incident_id]["activity"].append(document)

    def update_incident(self, incident_id, status, **details):
        self.updates.append((incident_id, status, details))
        self.incidents[incident_id].update(status=status, **details)

    def model_calls(self, incident_id, agent=None):
        return []


class ResolverAdapter:
    def resolve_target(self, request):
        return request.target

    def prepare_plan(self, request, incident_id, assessment, attempt_history=None):
        return RecoveryPlan(
            plan_id="temporary-plan",
            incident_id=incident_id,
            target=request.target,
            action="skip",
            proposed_action="skip",
            status="assessed",
            executable=False,
            reasoning=assessment.reasoning,
        )


class ResolverRunner:
    def __init__(self, worker):
        self.worker = worker
        self.investigations = SimpleNamespace(assessment=lambda assessment_id: worker.prior_assessment)
        self.request = None
        self.request_id = None
        self.context = None

    async def assess_resolution(self, request, incident_id, request_id=None, **context):
        self.request = request
        self.request_id = request_id
        self.context = context
        return AgentAssessment(
            action="skip",
            reasoning="The export window has passed.",
            confidence="high",
            evidence_refs=["catalog:crm_sync"],
            missing_evidence=[],
            incident_id=incident_id,
            investigation_id="investigation-1",
            assessment_id="assessment-1",
            call_id="call-1",
            investigation_status="completed",
            target=TARGET,
        )

    def triage_facts(self, request, incident_id):
        assert request.triage is not None
        assert request.triage.incident_id == incident_id
        return [{
            "reference": "evidence:triage:1",
            "source": "airflow:task_state",
            "observed_at": "2026-12-01T01:00:00+00:00",
            "available": True,
            "authority": "verified",
            "data": {"state": "failed"},
        }]


def test_private_resolver_stores_model_skip_without_a_recovery_operation():
    worker = ResolverWorker()
    runner = ResolverRunner(worker)
    app = create_app(worker=worker, adapter=ResolverAdapter(), runner=runner)

    with TestClient(app) as client:
        response = client.post(
            "/resolve",
            json={
                "dag_id": "crm_sync",
                "task_id": "extract",
                "target": TARGET,
                "pipeline_id": "pl_crm_sync",
                "pipeline_type": "batch_etl",
            },
        )

    assert response.status_code == 200, response.text
    decision = response.json()
    assert decision["action"] == "skip"
    assert decision["status"] == "skipped"
    assert decision["proposed_action"] == "skip"
    assert decision["plan_id"] == "plan-investigation-1"
    assert decision["assessment_id"] == "assessment-1"
    assert runner.request.triage is None
    assert runner.request_id == "resolve:incident-1"
    stored = worker.get_plan("plan-investigation-1", 1)["plan"]
    assert stored["operations"] == []
    assert worker.updates[-1][1] == "skipped"


def test_internal_resolve_again_uses_only_the_stored_feedback_and_prior_assessment():
    from datetime import datetime, timezone
    from app.domain.models import PipelineEvent

    worker = ResolverWorker()
    incident = worker.open_incident(ActionTarget.model_validate(TARGET))
    incident["events"] = [PipelineEvent(
        event_id="event-1",
        pipeline_id="pl_crm_sync",
        pipeline_type="batch_etl",
        timestamp=datetime(2026, 12, 1, 1, tzinfo=timezone.utc),
        status="failed",
        target=TARGET,
    ).model_dump(mode="json")]
    incident["activity"].append({
        "kind": "resolution_plan_assessment",
        "plan_id": "plan-review",
        "version": 3,
        "assessment_id": "assessment-prior",
    })
    source_plan = RecoveryPlan(
        plan_id="plan-review",
        incident_id="incident-1",
        version=3,
        target=ActionTarget.model_validate(TARGET),
        status="rejected",
        reasoning="The reviewer requested another investigation.",
    )
    worker.plans[(source_plan.plan_id, source_plan.version)] = source_plan.model_dump(mode="json")
    worker.prior_assessment = {
        "incident_id": "incident-1",
        "investigation_id": "investigation-1",
        "document": {
            "agent": "resolve",
            "identity": {
                "assessment_id": "assessment-prior",
                "incident_id": "incident-1",
                "investigation_id": "investigation-1",
                "call_id": "call-prior",
            },
            "investigation_status": "completed",
            "action": "retry",
            "reasoning": "The source column changed.",
            "confidence": "high",
        },
    }
    worker.plan_assessments[("plan-review", 3)] = "assessment-prior"
    worker.plans[("plan-review", 3)]["status"] = "rejected"
    worker.plans[("plan-review", 3)]["operations"] = [
        {"operation_id": "rerun", "kind": "rerun_task", "target": TARGET}
    ]
    worker.operation_records[("plan-review", 3)] = []
    worker.incidents["incident-1"].update(
        verification_status="unknown",
        output_evidence={"state": "not checked"},
    )
    runner = ResolverRunner(worker)
    app = create_app(worker=worker, adapter=ResolverAdapter(), runner=runner)

    with TestClient(app, client=("127.0.0.1", 4321)) as client:
        response = client.post(
            "/internal/incidents/incident-1/resolve",
            json={
                "request_id": "resolve-request-new",
                "prior_assessment_id": "assessment-prior",
                "reviewer_feedback": "Refresh the task state.",
                "plan_id": "plan-review",
                "plan_version": 3,
                "investigation_id": "investigation-1",
            },
        )

    assert response.status_code == 200, response.text
    assert response.json()["plan_version"] == 4
    assert runner.request.triage is None
    assert runner.request_id == "resolve-request-new"
    assert runner.context["reviewer_feedback"] == "Refresh the task state."
    previous = runner.context["previous_resolution"]
    assert previous["assessment"]["identity"]["assessment_id"] == "assessment-prior"
    assert previous["plan"] == {
        "plan_id": "plan-review",
        "version": 3,
        "status": "rejected",
        "operations": [{"operation_id": "rerun", "kind": "rerun_task", "target": TARGET}],
    }
    assert previous["operations_attempted"] == []
    assert previous["verification"] == {
        "status": "unknown",
        "observations": {"state": "not checked"},
    }
    assert previous["assessment"]["action"] == "retry"
    assert previous["assessment"]["reasoning"] == "The source column changed."
    assert "triage" not in str(previous).lower()


def test_previous_resolution_context_keeps_recorded_operation_and_verified_observation():
    from app.agents.context import build_previous_resolution_context

    previous = build_previous_resolution_context(
        {
            "agent": "resolve",
            "identity": {
                "assessment_id": "assessment-2",
                "incident_id": "incident-1",
                "investigation_id": "investigation-2",
                "call_id": "call-2",
            },
            "action": "retry",
            "reasoning": "The repair passed the live schema check.",
        },
        {
            "plan": {
                "plan_id": "plan-2",
                "version": 2,
                "status": "executing",
                "triage": {"action": "skip", "reasoning": "Do not include this."},
                "operations": [{"operation_id": "rerun", "kind": "rerun_task", "target": TARGET}],
            },
            "operations": [{
                "operation_key": "[\"plan-2\",2,\"rerun\"]",
                "operation": {"operation_id": "rerun", "kind": "rerun_task", "target": TARGET},
                "status": "succeeded",
                "result": {"accepted": True},
            }],
            "verification": {"status": "task_recovery_observed", "observations": {"state": "success"}},
        },
    )

    assert previous["assessment"]["action"] == "retry"
    assert previous["assessment"]["reasoning"] == "The repair passed the live schema check."
    assert previous["plan"]["status"] == "executing"
    assert previous["operations_attempted"][0]["status"] == "succeeded"
    assert previous["operations_attempted"][0]["result"] == {"accepted": True}
    assert previous["verification"] == {
        "status": "task_recovery_observed",
        "observations": {"state": "success"},
    }
    assert "triage" not in str(previous).lower()


def test_internal_triage_handoff_sends_cited_facts_without_triage_conclusions():
    from datetime import datetime, timezone
    from app.domain.models import PipelineEvent, TriageDecision

    worker = ResolverWorker()
    incident = worker.open_incident(ActionTarget.model_validate(TARGET))
    event = PipelineEvent(
        event_id="event-1",
        pipeline_id="pl_crm_sync",
        pipeline_type="batch_etl",
        timestamp=datetime(2026, 12, 1, 1, tzinfo=timezone.utc),
        status="failed",
        target=TARGET,
    )
    incident["events"] = [event.model_dump(mode="json")]
    incident["triage"] = TriageDecision(
        event_id="event-1",
        action="skip",
        reasoning="The old conclusion must not guide resolution.",
        confidence="low",
        evidence_refs=["evidence:triage:1"],
        investigation_id="triage-investigation",
        assessment_id="triage-assessment",
        incident_id="incident-1",
        target=TARGET,
    ).model_dump(mode="json")
    worker.prior_assessment = {
        "incident_id": "incident-1",
        "investigation_id": "triage-investigation",
        "document": {
            "agent": "triage",
            "identity": {
                "assessment_id": "triage-assessment",
                "incident_id": "incident-1",
                "investigation_id": "triage-investigation",
                "call_id": "triage-call",
            },
            "target": TARGET,
            "investigation_status": "completed",
            "action": "skip",
            "reasoning": "The old conclusion must not guide resolution.",
            "confidence": "low",
            "evidence_refs": ["evidence:triage:1"],
            "missing_evidence": [],
            "investigation_question": "What does the live task state show?",
        },
    }
    runner = ResolverRunner(worker)
    app = create_app(worker=worker, adapter=ResolverAdapter(), runner=runner)

    with TestClient(app, client=("127.0.0.1", 4321)) as client:
        response = client.post(
            "/internal/incidents/incident-1/resolve",
            json={
                "request_id": "triage-resolve-1",
                "triage_assessment_id": "triage-assessment",
                "investigation_question": "What does the live task state show?",
            },
        )

    assert response.status_code == 200, response.text
    assert runner.request.triage is None
    assert runner.request.question == "What does the live task state show?"
    assert [fact.reference for fact in runner.context["gathered_facts"]] == ["evidence:triage:1"]
