from types import SimpleNamespace

from fastapi.testclient import TestClient

from app.domain.models import TriageDecision
from app.main import create_app


class TriageWorker:
    def __init__(self):
        self.store = SimpleNamespace(initialize=lambda: None)
        self.updates = []
        self.activity = []

    def intake_event(self, event, enqueue=True):
        assert enqueue is False
        return {"incident_id": "incident-1"}

    def update_incident(self, incident_id, status, **details):
        self.updates.append((incident_id, status, details))

    def record_activity(self, incident_id, document):
        self.activity.append((incident_id, document))


class TriageRunner:
    def __init__(self):
        self.saved = []
        self.queued = []
        self.investigations = SimpleNamespace(
            save_assessment=lambda **values: self.saved.append(values),
            save_triage_and_queue_resolution=lambda **values: self.queued.append(values),
        )

    async def triage(self, event, incident_id, request_id=None, persist=True):
        assert incident_id == "incident-1"
        assert persist is False
        return TriageDecision(
            event_id=event.event_id,
            action="retry",
            reasoning="The failure evidence supports a bounded retry.",
            confidence="high",
            evidence_refs=["event:" + event.event_id],
            missing_evidence=[],
            investigation_question="Does the current source schema contain the expected column?",
            incident_id=incident_id,
            investigation_id="triage-investigation-1",
            assessment_id="triage-assessment-1",
            investigation_status="completed",
        )

    @staticmethod
    def stored_assessment_document(decision, agent):
        return {"agent": agent, "assessment_id": decision.assessment_id}


def test_public_triage_stores_its_assessment_without_queuing_resolution():
    worker = TriageWorker()
    runner = TriageRunner()
    app = create_app(worker=worker, adapter=object(), runner=runner)

    with TestClient(app) as client:
        response = client.post(
            "/triage",
            json={
                "event_id": "event-1",
                "pipeline_id": "pl_crm_sync",
                "pipeline_type": "batch_etl",
                "timestamp": "2026-12-01T01:00:00Z",
                "status": "failed",
            },
        )

    assert response.status_code == 200, response.text
    assert response.json()["investigation_question"]
    assert len(runner.saved) == 1
    assert runner.queued == []
    assert worker.updates[0][1] == "assessed"
    assert worker.activity[0][1]["kind"] == "agent_assessment_saved"
