from datetime import datetime, timezone

import pytest

from app.domain.models import PipelineEvent, TriageDecision
from app.workflows.triage import run_triage


class FakeInvestigations:
    def __init__(self):
        self.calls = []

    def save_triage_and_queue_resolution(self, **values):
        self.calls.append(("save_and_queue", values))
        return True

    def save_assessment(self, **values):
        self.calls.append(("save", values))
        return True


class FakeWorker:
    def __init__(self):
        self.calls = []
        self.activities = []

    def intake_event(self, event, *, enqueue):
        self.calls.append(("intake", enqueue))
        return {"incident_id": "incident-1"}

    def record_activity(self, incident_id, document):
        self.activities.append((incident_id, document))


class FakeRunner:
    def __init__(self):
        self.investigations = FakeInvestigations()
        self.calls = []

    async def triage(self, event, incident_id, *, request_id, persist):
        self.calls.append((incident_id, request_id, persist))
        return TriageDecision(
            event_id=event.event_id,
            incident_id=incident_id,
            investigation_id="investigation-1",
            assessment_id="assessment-1",
            call_id="call-1",
            target=event.target,
            investigation_status="completed",
            action="escalate",
            reasoning="The current evidence needs a resolution check.",
            confidence="medium",
            evidence_refs=["context:original_observation"],
            missing_evidence=[],
            investigation_question="Can task state explain the current failure?",
        )

    @staticmethod
    def stored_assessment_document(decision, agent):
        return {"agent": agent, "assessment_id": decision.assessment_id, "action": decision.action}


def event():
    return PipelineEvent(
        event_id="event-1",
        pipeline_id="pl_crm_sync",
        pipeline_type="batch_etl",
        timestamp=datetime.now(timezone.utc),
        status="failed",
        error_message="The source timed out.",
    )


@pytest.mark.asyncio
async def test_background_triage_saves_before_it_queues_resolution():
    worker = FakeWorker()
    runner = FakeRunner()

    decision = await run_triage(event(), worker, runner, queue_resolution=True)

    assert decision.investigation_question
    assert worker.calls == [("intake", False)]
    assert runner.calls == [("incident-1", "triage:event-1", False)]
    operation, values = runner.investigations.calls[0]
    assert operation == "save_and_queue"
    assert values["assessment_id"] == "assessment-1"
    assert values["request_id"] == "resolve:triage:event-1"
    assert values["assessment"]["agent"] == "triage"
    assert worker.activities[0][1]["kind"] == "agent_assessment_saved"


@pytest.mark.asyncio
async def test_public_triage_stores_an_assessment_without_automatic_resolution():
    worker = FakeWorker()
    runner = FakeRunner()

    await run_triage(event(), worker, runner)

    assert [kind for kind, _ in runner.investigations.calls] == ["save"]
    assert runner.calls[0][2] is False
    assert worker.activities[0][1]["assessment_id"] == "assessment-1"
