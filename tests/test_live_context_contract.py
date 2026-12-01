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


@pytest.mark.asyncio
async def test_free_router_records_the_model_that_served_the_request(span_exporter):
    import json
    import httpx
    from tests.test_triage_runtime_contract import event, response
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)
    def provider(request):
        body = json.loads(request.content)
        result = response(body, "record_assessment", {"action": "escalate", "reasoning": "The current evidence needs review.", "confidence": "medium", "evidence_refs": ["context:original_observation"], "missing_evidence": []})
        document = result.json()
        document["model"] = "selected/model:free"
        return httpx.Response(200, json=document)
    runner = AgentRunner(worker, transport=httpx.MockTransport(provider), settings=ModelSettings(api_key="offline", model="openrouter/free"), investigations=investigations)
    result = await runner.triage(event(), "incident-1")
    assert result.investigation_status == "completed"
    assert worker.settlements[0]["usage"]["response_model"] == "selected/model:free"
    span = next(span for span in span_exporter.get_finished_spans() if span.name == "model.request")
    assert span.attributes["llm.model_name"] == "selected/model:free"
    assert span.attributes["llm.request.model"] == "openrouter/free"


def test_wire_reuses_unchanged_state_sections_without_removing_new_observations():
    import json
    baseline = {"task_definitions": [{"task_id": "load", "retries": 3}], "run": {"state": "failed"}, "snapshot": {"state": "failed", "observed_at": "old"}}
    current = {**baseline, "snapshot": {"state": "failed", "observed_at": "new"}}
    session = SimpleNamespace(clean=lambda value: value, initial_state=baseline)
    message = {"role": "tool", "content": json.dumps({"source": "airflow:task_state", "data": current, "reference": "evidence:state:1"})}
    result = AgentSession.clean_message(session, message)
    data = json.loads(result["content"])["data"]
    assert data["task_definitions"] == {"same_as": "context:fresh_state.data.task_definitions"}
    assert data["run"] == {"same_as": "context:fresh_state.data.run"}
    assert data["snapshot"]["observed_at"] == "new"
    assert current["task_definitions"] == baseline["task_definitions"]
