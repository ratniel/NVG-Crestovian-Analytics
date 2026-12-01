from types import SimpleNamespace

import pytest

from app.agents.runtime import AgentRunner, AgentSession, AgentAssessment, ModelSettings
from app.domain.models import ActionTarget, PipelineEvent, ResolveRequest
from tests.test_triage_runtime_contract import FakeInvestigations, FakeWorker


def target():
    return ActionTarget(airflow_instance="local", dag_id="web_analytics", run_id="run-1", task_id="aggregate_metrics", observed_try_number=4)


class Backend:
    def __init__(self):
        self.reads = []

    def resolve_target(self, request):
        return request.target

    def run_history(self, selected):
        return []

    async def inspect(self, kind, selected, **kwargs):
        self.reads.append(kind)
        data = {"key": "web_analytics_user_column", "exists": False, "value": None, "effective_value": "user_uuid"} if kind == "configuration" else {}
        return {"source": "airflow:" + kind, "available": True, "observed_at": "2026-12-01T08:00:00Z", "data": data}


@pytest.mark.asyncio
async def test_resolution_keeps_the_original_captured_failure():
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)
    original = PipelineEvent(event_id="callback-4", pipeline_id="pl_web_analytics", pipeline_type="batch_etl", timestamp="2026-12-01T07:55:00Z", status="failed", error_code="UNDEFINED_COLUMN", error_message="column user_uuid does not exist", rows_processed=0, target=target())
    worker.get_incident = lambda incident_id: {"events": [original.model_dump(mode="json")], "activity": []}
    runner = AgentRunner(worker, Backend(), settings=ModelSettings(api_key="offline"), investigations=investigations)
    captured = []
    async def assess(event, *args, **kwargs):
        captured.append(event)
        return AgentAssessment(action="escalate", reasoning="Review the failing column.", confidence="medium", evidence_refs=["context:original_observation"], missing_evidence=[])
    runner._run = assess
    runner.persist_assessment = lambda *args: None
    await runner._resolve_assessment(ResolveRequest(dag_id="web_analytics", task_id="aggregate_metrics", target=target()), "incident-1")
    assert captured[0].error_message == original.error_message
    assert captured[0].error_code == original.error_code
    assert captured[0].timestamp == original.timestamp
    assert captured[0].rows_processed == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("agent", ["triage", "resolve"])
async def test_only_resolution_initial_context_reads_its_allowed_configuration(agent):
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)
    backend = Backend()
    runner = AgentRunner(worker, backend, settings=ModelSettings(api_key="offline"), investigations=investigations)
    event = PipelineEvent(event_id="callback-4", pipeline_id="pl_web_analytics", pipeline_type="batch_etl", timestamp="2026-12-01T07:55:00Z", status="failed", target=target())
    session = AgentSession(runner, "incident-1", agent, event)
    context = await runner.initial_context(session)
    assert ("configuration" in backend.reads) is (agent == "resolve")
    if agent == "resolve":
        assert context.configuration["web_analytics_user_column"]["effective_value"] == "user_uuid"
        assert context.configuration["web_analytics_user_column"]["available"] is True
    else:
        assert context.configuration == {}
