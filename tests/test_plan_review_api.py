from types import SimpleNamespace

from fastapi.testclient import TestClient

from app.main import create_app
from app.agents.context import InvestigationIdentity


class ReviewWorker:
    def __init__(self):
        self.store = SimpleNamespace(initialize=lambda: None)
        self.calls = []
        self.incident_updates = []
        self.plan = {
            "plan_id": "plan-1",
            "version": 3,
            "incident_id": "incident-1",
            "status": "pending_approval",
            "executable": True,
            "target": {
                "airflow_instance": "local",
                "dag_id": "crm_sync",
                "run_id": "run-1",
                "task_id": "extract",
                "map_index": -1,
                "observed_try_number": 2,
            },
            "reasoning": "The source recovered.",
        }
        self.created = True

    def get_plan(self, plan_id, version=None):
        assert plan_id == self.plan["plan_id"]
        assert version == self.plan["version"]
        return {"plan": self.plan, "approval": None}

    def get_incident(self, incident_id):
        assert incident_id == "incident-1"
        return {
            "activity": [
                {
                    "kind": "resolution_plan_assessment",
                    "plan_id": "plan-1",
                    "version": 3,
                    "assessment_id": "assessment-3",
                }
            ]
        }

    def reject_plan_and_queue_resolution(self, **values):
        self.calls.append(values)
        identity = InvestigationIdentity(
            incident_id="incident-1",
            investigation_id="investigation-4",
            agent="resolve",
            request_id=values["request_id"],
        )
        return identity, self.created

    def update_incident(self, incident_id, status, **details):
        self.incident_updates.append((incident_id, status, details))


def test_resolve_again_uses_stored_assessment_and_replays_same_request():
    worker = ReviewWorker()
    app = create_app(worker=worker, adapter=object(), runner=object())

    with TestClient(app) as client:
        payload = {
            "version": 3,
            "request_id": "review-request-1",
            "reviewer_feedback": "Refresh the task state.",
        }
        first = client.post("/plans/plan-1/resolve-again", json=payload)
        worker.created = False
        repeated = client.post("/plans/plan-1/resolve-again", json=payload)

    assert first.status_code == 200
    assert repeated.status_code == 200
    assert first.json() == {
        "plan_id": "plan-1",
        "version": 3,
        "incident_id": "incident-1",
        "request_id": "review-request-1",
        "investigation_id": "investigation-4",
        "created": True,
        "status": "resolving",
    }
    assert repeated.json()["created"] is False
    expected_call = {
        "plan_id": "plan-1",
        "version": 3,
        "request_id": "review-request-1",
        "prior_assessment_id": "assessment-3",
        "reviewer_feedback": "Refresh the task state.",
    }
    assert worker.calls == [expected_call, expected_call]
    assert worker.incident_updates == [
        ("incident-1", "resolving", {"reason": "Reviewer requested a new investigation."}),
        ("incident-1", "resolving", {"reason": "Reviewer requested a new investigation."}),
    ]


def test_resolve_again_requires_a_stored_assessment_link():
    worker = ReviewWorker()
    worker.get_incident = lambda incident_id: {"activity": []}
    app = create_app(worker=worker, adapter=object(), runner=object())

    with TestClient(app) as client:
        response = client.post(
            "/plans/plan-1/resolve-again",
            json={"version": 3, "request_id": "review-request-1"},
        )

    assert response.status_code == 409
    assert worker.calls == []
