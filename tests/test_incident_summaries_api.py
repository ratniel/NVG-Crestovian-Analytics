from types import SimpleNamespace

from fastapi.testclient import TestClient

from app.main import create_app


class SummaryWorker:
    def __init__(self):
        self.store = SimpleNamespace(initialize=lambda: None)
        self.limits = []

    def list_incident_summaries(self, limit):
        self.limits.append(limit)
        return [{
            "incident_id": "incident-1",
            "status": "pending_approval",
            "target": {"dag_id": "crm_sync", "task_id": "extract"},
            "latest_event": {"timestamp": "2026-12-01T10:00:00+00:00"},
            "latest_activity": {"kind": "plan"},
            "selected_plan": {"plan_id": "plan-1", "version": 2, "status": "pending_approval", "assessment_id": "assessment-2"},
            "agent_usage": {},
        }]

    def list_incidents(self, limit):
        raise AssertionError("The dashboard list must use batched summaries")


def test_incident_list_uses_batched_summaries_and_keeps_shared_fields():
    worker = SummaryWorker()
    app = create_app(worker=worker, adapter=object(), runner=object())

    with TestClient(app) as client:
        response = client.get("/incidents?limit=25")

    assert response.status_code == 200
    assert worker.limits == [25]
    summary = response.json()[0]
    assert summary["selected_plan"]["assessment_id"] == "assessment-2"
    assert summary["latest_event"]["timestamp"] == "2026-12-01T10:00:00+00:00"
    assert summary["phoenix_url"] == "http://localhost:6006/"
