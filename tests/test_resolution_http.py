import json

import httpx

from app.worker_main import HTTPResolver
from app.workflows.events import AirflowWorker


def test_http_resolver_forwards_the_stored_job_to_the_private_service():
    job = {
        "incident_id": "incident-1",
        "document": {
            "request_id": "resolve-request-1",
            "prior_assessment_id": "assessment-1",
            "reviewer_feedback": "Refresh the task state.",
            "plan_id": "plan-1",
            "plan_version": 3,
            "investigation_id": "investigation-2",
        },
    }
    seen = []

    def transport(request):
        seen.append(request)
        return httpx.Response(
            200,
            json={
                "dag_id": "web_analytics",
                "task_id": "aggregate_metrics",
                "action": "escalate",
                "reasoning": "A new plan is ready for review.",
                "status": "pending_approval",
                "proposed_action": "retry",
                "incident_id": "incident-1",
                "plan_id": "plan-1",
                "plan_version": 4,
            },
        )

    resolver = HTTPResolver(transport=httpx.MockTransport(transport))
    try:
        result = resolver(job)
    finally:
        resolver.close()

    assert result.incident_id == "incident-1"
    assert seen[0].url.path == "/internal/incidents/incident-1/resolve"
    assert json.loads(seen[0].content) == job["document"]


def test_worker_delivers_queued_resolve_jobs_once():
    job = {
        "job_id": "resolve:resolve-request-1",
        "incident_id": "incident-1",
        "kind": "resolve",
        "document": {"request_id": "resolve-request-1"},
        "delivery_attempts": 1,
    }

    class QueueWorker:
        def __init__(self):
            self.finished = []
            self.activities = []

        def claim_job(self, worker_id, lease_seconds):
            assert worker_id == "worker-1"
            return job

        def record_activity(self, incident_id, document):
            self.activities.append((incident_id, document))

        def finish_job(self, job_id, worker_id, delivery_attempts):
            self.finished.append((job_id, worker_id, delivery_attempts))

    queue = QueueWorker()
    calls = []
    processor = AirflowWorker(queue, object(), resolver=lambda selected: calls.append(selected) or {"status": "queued"})

    result = processor.run_once("worker-1")

    assert result == {"status": "queued"}
    assert calls == [job]
    assert queue.activities == [("incident-1", {"kind": "resolution_result", "result": {"status": "queued"}})]
    assert queue.finished == [(job["job_id"], "worker-1", 1)]
