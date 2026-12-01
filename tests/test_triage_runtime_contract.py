import json
from datetime import datetime, timezone
from types import SimpleNamespace

import httpx
import pytest

from app.agents.runtime import AgentAssessment, AgentRunner, AgentSession, ModelSettings
from app.agents.context import EvidenceItem, validate_assessment_reasoning
from app.agents.tools import EvidenceTools, EvidenceRead
from app.agents.context import InvestigationIdentity
from app.domain.models import ActionTarget, PipelineEvent, RecoveryPlan, ResolveRequest, TriageDecision


class FakeInvestigations:
    def __init__(self):
        self.model_requests = 0
        self.evidence_reads = 0
        self.evidence = {}
        self.assessments = {}
        self.requests = {}

    def create_or_get(self, *, incident_id, agent, request_id=None, investigation_id=None):
        key = (incident_id, agent, request_id)
        created = key not in self.requests
        identity = self.requests.setdefault(key, InvestigationIdentity(incident_id=incident_id, agent=agent, investigation_id="investigation-1", request_id=request_id))
        return identity, created

    def reserve_model_request(self, *, investigation_id, call_id, request_limit):
        self.model_requests += 1
        if self.model_requests > request_limit:
            raise AssertionError("request limit was exceeded")
        return {"request_number": self.model_requests, "remaining": request_limit - self.model_requests, "new_request": True}

    def reserve_evidence_read(self, *, investigation_id, read_id, read_limit):
        self.evidence_reads += 1
        if self.evidence_reads > read_limit:
            raise AssertionError("read limit was exceeded")
        return {"read_number": self.evidence_reads, "remaining": read_limit - self.evidence_reads, "new_read": True}

    def register_evidence(self, investigation_id, evidence):
        self.evidence.setdefault(investigation_id, {})[evidence.reference] = evidence
        return True

    def evidence_for(self, investigation_id):
        return list(self.evidence.get(investigation_id, {}).values())

    def save_assessment(self, **kwargs):
        self.saved_assessment = kwargs
        self.assessments[kwargs["assessment_id"]] = {"document": kwargs["document"]}
        return True

    def assessment(self, assessment_id):
        return self.assessments[assessment_id]

    def link_model_call(self, call_id, investigation_id):
        return None


class FakeWorker:
    def __init__(self, investigations):
        self.calls = []
        self.activities = []
        self.settlements = []
        self.investigations = investigations

    def get_incident(self, incident_id):
        return {"incident_id": incident_id, "activity": list(self.activities)}

    def record_activity(self, incident_id, document):
        self.activities.append(document)

    def reserve_agent_step(self, incident_id, agent, kind, **kwargs):
        return {"started_at": datetime.now(timezone.utc)}

    def reserve_model_call(self, call_id, incident_id, agent, maximum_cost, *, investigation_id, request_limit):
        self.investigations.model_requests += 1
        assert self.investigations.model_requests <= request_limit
        self.calls.append({"call_id": call_id, "incident_id": incident_id, "agent": agent})
        return {"new_reservation": True}

    def settle_model_call(self, call_id, actual_cost=None, usage=None):
        self.settlements.append({"call_id": call_id, "actual_cost": actual_cost, "usage": usage})


def event():
    return PipelineEvent(
        event_id="triage-event",
        pipeline_id="pl_crm_sync",
        pipeline_type="batch_etl",
        timestamp=datetime.now(timezone.utc),
        status="failed",
        error_message="The source request timed out.",
    )


def test_bounded_logs_keep_cursor_position_after_character_truncation():
    document = {
        "source": "airflow:logs",
        "available": True,
        "data": {"segments": [{
            "task_id": "extract",
            "try_number": 2,
            "cursor": 4,
            "next_cursor": 7,
            "lines": ["x" * 5000, "second", "third"],
        }]},
    }

    bounded = EvidenceTools(SimpleNamespace(clean=lambda value: value)).bound_logs(document, EvidenceRead(kind="logs", line_count=3))
    segment = bounded["data"]["segments"][0]

    assert bounded["truncated"] is True
    assert segment["lines"] == ["x" * 4000]
    assert segment["cursor"] == 4
    assert segment["next_cursor"] == 5
    assert segment["task_id"] == "extract"
    assert segment["try_number"] == 2


def test_session_uses_shared_reasoning_validator_for_all_sentence_marks():
    session = SimpleNamespace(
        agent="triage",
        evidence={"context:catalog": {}},
        clean=lambda value: value,
        activity=lambda *args, **kwargs: None,
    )

    with pytest.raises(ValueError):
        AgentSession.finish(session, action="retry", reasoning="First. Second! Third? Fourth.", confidence="low", evidence_refs=["context:catalog"], missing_evidence=[])

    with pytest.raises(ValueError):
        validate_assessment_reasoning("One. Two. Three. Four.", "triage")


def test_stored_assessment_document_serializes_decision_target_models():
    target = ActionTarget(
        airflow_instance="local",
        dag_id="crm_sync",
        run_id="run-1",
        task_id="extract",
        observed_try_number=2,
    )
    decision = TriageDecision(
        event_id="triage-event",
        action="escalate",
        reasoning="The available evidence is incomplete.",
        confidence="low",
        evidence_refs=["context:original_observation"],
        incident_id="incident-1",
        investigation_id="investigation-1",
        assessment_id="assessment-1",
        target=target,
    )

    stored = AgentRunner.stored_assessment_document(decision, "triage")

    assert stored["target"] == target.model_dump(mode="json")


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["source", "configuration", "schema"])
async def test_triage_read_boundary_rejects_resolution_only_evidence(kind):
    result = json.loads(await EvidenceTools(SimpleNamespace(agent="triage")).read_evidence(kind=kind))

    assert result["available"] is False
    assert result["error_type"] == "unsupported_read"


def response(body, name, arguments, *, extra_calls=()):
    calls = [{"id": f"call-{name}", "type": "function", "function": {"name": name, "arguments": json.dumps(arguments)}}]
    for index, (extra_name, extra_arguments) in enumerate(extra_calls):
        calls.append({"id": f"call-extra-{index}", "type": "function", "function": {"name": extra_name, "arguments": json.dumps(extra_arguments)}})
    return httpx.Response(
        200,
        json={
            "id": "completion",
            "model": body["model"],
            "choices": [{"index": 0, "message": {"role": "assistant", "content": None, "tool_calls": calls}, "finish_reason": "tool_calls"}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 20, "total_tokens": 120},
        },
    )


@pytest.mark.asyncio
async def test_duplicate_triage_request_returns_saved_assessment_without_provider_call():
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)
    requests = []

    def provider(request):
        body = json.loads(request.content)
        requests.append(body)
        return response(body, "record_assessment", {
            "action": "escalate",
            "reasoning": "The available evidence does not support recovery.",
            "confidence": "low",
            "evidence_refs": ["context:original_observation"],
            "missing_evidence": ["task definition"],
        })

    runner = AgentRunner(
        worker,
        transport=httpx.MockTransport(provider),
        settings=ModelSettings(api_key="test-key"),
        investigations=investigations,
    )
    first = await runner.triage(event(), "incident-duplicate", request_id="delivery-1")
    second = await runner.triage(event(), "incident-duplicate", request_id="delivery-1")

    assert first.assessment_id == second.assessment_id
    assert len(requests) == 1
    assert investigations.model_requests == 1


@pytest.mark.asyncio
async def test_stopped_triage_keeps_its_stop_reason_when_catalog_policy_is_missing(monkeypatch):
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)
    runner = AgentRunner(worker, investigations=investigations)

    async def stopped(*args, **kwargs):
        return AgentAssessment(
            action="escalate",
            reasoning="The investigation stopped before a valid assessment.",
            confidence="low",
            evidence_refs=["context:original_observation"],
            missing_evidence=["validated agent assessment"],
            incident_id="stopped-policy",
            investigation_id="investigation-1",
            assessment_id="assessment-1",
            investigation_status="stopped",
            stop_reason="The provider request failed.",
        )

    monkeypatch.setattr(runner, "_run", stopped)
    decision = await runner.triage(event().model_copy(update={"pipeline_id": "missing-catalog-entry"}), "stopped-policy")

    assert decision.investigation_status == "stopped"
    assert decision.stop_reason == "The provider request failed."
    assert decision.reasoning == "The investigation stopped before a valid assessment."


@pytest.mark.asyncio
async def test_triage_uses_a_factory_created_function_agent_for_a_real_tool_round(monkeypatch):
    from llama_index.core.agent.workflow import FunctionAgent
    from app.agents import triage_agent

    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)
    requests = []
    created_agents = []
    factory = getattr(triage_agent, "build_triage_agent")

    def capture_factory(*args, **kwargs):
        agent = factory(*args, **kwargs)
        created_agents.append(agent)
        return agent

    monkeypatch.setattr(triage_agent, "build_triage_agent", capture_factory)

    def provider(request):
        body = json.loads(request.content)
        requests.append(body)
        if len(requests) == 1:
            return response(body, "read_evidence", {"kind": "catalog"})
        result = json.loads(next(message["content"] for message in body["messages"] if message.get("role") == "tool"))
        return response(body, "record_assessment", {
            "action": "escalate",
            "reasoning": "The catalog needs review.",
            "confidence": "low",
            "evidence_refs": [result["reference"]],
            "missing_evidence": [],
        })

    decision = await AgentRunner(
        worker,
        transport=httpx.MockTransport(provider),
        settings=ModelSettings(api_key="test-key"),
        investigations=investigations,
    ).triage(event(), "function-agent-triage")

    assert decision.investigation_status == "completed"
    assert len(requests) == 2
    assert len(created_agents) == 1
    assert isinstance(created_agents[0], FunctionAgent)


@pytest.mark.asyncio
async def test_resolution_uses_a_factory_created_function_agent_for_a_real_tool_round(monkeypatch):
    from llama_index.core.agent.workflow import FunctionAgent
    from app.agents import resolve_agent

    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)
    requests = []
    created_agents = []
    factory = resolve_agent.build_resolve_agent

    def capture_factory(*args, **kwargs):
        agent = factory(*args, **kwargs)
        created_agents.append(agent)
        return agent

    monkeypatch.setattr(resolve_agent, "build_resolve_agent", capture_factory)

    def provider(request):
        body = json.loads(request.content)
        requests.append(body)
        if len(requests) == 1:
            return response(body, "read_evidence", {"kind": "catalog"})
        result = json.loads(next(message["content"] for message in body["messages"] if message.get("role") == "tool"))
        return response(body, "record_assessment", {
            "action": "escalate",
            "reasoning": "The catalog needs review.",
            "confidence": "low",
            "evidence_refs": [result["reference"]],
            "missing_evidence": [],
        })

    assessment = await AgentRunner(
        worker,
        transport=httpx.MockTransport(provider),
        settings=ModelSettings(api_key="test-key"),
        investigations=investigations,
    )._run(event(), "function-agent-resolve", "resolve")

    assert assessment.investigation_status == "completed"
    assert len(requests) == 2
    assert len(created_agents) == 1
    assert isinstance(created_agents[0], FunctionAgent)


@pytest.mark.asyncio
async def test_triage_cannot_read_source_even_when_provider_requests_hidden_tool_kind():
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)
    requests = []

    def provider(request):
        body = json.loads(request.content)
        requests.append(body)
        tool_results = [message for message in body["messages"] if message.get("role") == "tool"]
        if not tool_results:
            return response(body, "read_evidence", {"kind": "source"})
        result = json.loads(tool_results[-1]["content"])
        assert result.get("rejected")
        return response(body, "record_assessment", {
            "action": "escalate",
            "reasoning": "The source read was rejected at the tool boundary.",
            "confidence": "low",
            "evidence_refs": ["context:original_observation"],
            "missing_evidence": ["permitted source access"],
        })

    decision = await AgentRunner(
        worker,
        transport=httpx.MockTransport(provider),
        settings=ModelSettings(api_key="test-key"),
        investigations=investigations,
    ).triage(event(), "incident-source-boundary")

    assert decision.investigation_status == "completed"
    assert "local:" not in json.dumps(requests)
    assert "airflow/dags" not in json.dumps(requests)


@pytest.mark.asyncio
async def test_oversized_provider_response_is_stopped_and_keeps_unknown_cost_reserved():
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)

    def provider(request):
        return httpx.Response(200, content=b'{"choices":[]}' + b"x" * 140_000)

    decision = await AgentRunner(
        worker,
        transport=httpx.MockTransport(provider),
        settings=ModelSettings(api_key="test-key"),
        investigations=investigations,
    ).triage(event(), "incident-oversized-response")

    assert decision.investigation_status == "stopped"
    assert len(worker.settlements) == 1
    assert worker.settlements[0]["actual_cost"] is None
    assert worker.settlements[0]["usage"]["status"] == "response_too_large"


@pytest.mark.asyncio
async def test_malformed_provider_response_stops_without_fabricating_usage():
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)

    def provider(request):
        return httpx.Response(200, content=b"not-json")

    decision = await AgentRunner(
        worker,
        transport=httpx.MockTransport(provider),
        settings=ModelSettings(api_key="test-key"),
        investigations=investigations,
    ).triage(event(), "incident-malformed-response")

    assert decision.investigation_status == "stopped"
    assert worker.settlements[0]["actual_cost"] is None
    assert worker.settlements[0]["usage"]["usage_known"] is False


@pytest.mark.asyncio
async def test_triage_uses_three_sequential_requests_and_final_request_only_allows_assessment():
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)
    requests = []
    evidence_refs = []

    def provider(request):
        body = json.loads(request.content)
        requests.append(body)
        if len(requests) == 1:
            return response(body, "read_evidence", {"kind": "logs", "line_count": 3})
        if len(requests) == 2:
            prior = [message for message in body["messages"] if message.get("role") == "tool"]
            evidence = json.loads(prior[-1]["content"])
            evidence_refs.append(evidence["reference"])
            return response(body, "read_evidence", {"kind": "history"})
        prior = [message for message in body["messages"] if message.get("role") == "tool"]
        assert len(prior) == 2
        evidence_refs.extend(json.loads(message["content"])["reference"] for message in prior)
        return response(body, "record_assessment", {
            "action": "retry",
            "reasoning": "The timeout follows a transient source failure.",
            "confidence": "medium",
            "evidence_refs": list(dict.fromkeys(evidence_refs)),
            "missing_evidence": [],
            "investigation_question": None,
        })

    runner = AgentRunner(
        worker,
        transport=httpx.MockTransport(provider),
        settings=ModelSettings(api_key="test-key"),
        investigations=investigations,
    )
    decision = await runner.triage(event(), "incident-1")

    assert decision.action == "retry"
    assert len(requests) == 3
    assert investigations.model_requests == 3
    assert [tool["function"]["name"] for tool in requests[-1]["tools"]] == ["record_assessment"]
    assert all(tool["function"]["name"] != "read_evidence_batch" for tool in requests[0]["tools"])


@pytest.mark.asyncio
async def test_policy_adjustment_uses_registered_catalog_evidence_reference():
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)

    def provider(request):
        body = json.loads(request.content)
        return response(body, "record_assessment", {
            "action": "retry",
            "reasoning": "The catalog policy requires a controlled decision.",
            "confidence": "medium",
            "evidence_refs": ["context:original_observation"],
            "missing_evidence": [],
        })

    decision = await AgentRunner(
        worker,
        transport=httpx.MockTransport(provider),
        settings=ModelSettings(api_key="test-key"),
        investigations=investigations,
    ).triage(event().model_copy(update={"pipeline_id": "pl_web_analytics"}), "incident-policy-reference")
    registered = {item.reference for item in investigations.evidence_for(decision.investigation_id)}

    assert "context:catalog" in decision.evidence_refs
    assert set(decision.evidence_refs) <= registered


@pytest.mark.asyncio
async def test_multiple_tool_calls_are_rejected_without_reading_evidence():
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)
    requests = []
    backend_reads = []

    class Backend:
        async def inspect(self, kind, target, *, as_of, options):
            backend_reads.append(kind)
            return {"source": "test", "observed_at": as_of.isoformat(), "available": True, "data": {}}

    def provider(request):
        body = json.loads(request.content)
        requests.append(body)
        if len(requests) == 1:
            return response(body, "read_evidence", {"kind": "logs"}, extra_calls=(("read_evidence", {"kind": "history"}),))
        return response(body, "record_assessment", {
            "action": "escalate",
            "reasoning": "The provider returned two tool calls. The evidence remains incomplete.",
            "confidence": "low",
            "evidence_refs": ["context:original_observation"],
            "missing_evidence": ["provider response validation"],
        })

    runner = AgentRunner(
        worker,
        Backend(),
        transport=httpx.MockTransport(provider),
        settings=ModelSettings(api_key="test-key"),
        investigations=investigations,
    )
    result = await runner.triage(event(), "incident-2")

    assert result.action == "escalate"
    assert result.investigation_status == "stopped"
    assert backend_reads == []
    assert investigations.model_requests == 1
    rejected = [item for item in worker.activities if item.get("kind") == "agent_tool_rejected"]
    assert rejected[0]["requested_tools"] == ["read_evidence", "read_evidence"]


@pytest.mark.asyncio
async def test_initial_evidence_can_be_cited_without_a_tool_read():
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)
    requests = []

    def provider(request):
        body = json.loads(request.content)
        requests.append(body)
        context = json.loads(body["messages"][1]["content"])
        assert context["evidence_refs"]["original_observation"] == "context:original_observation"
        assert "The source request timed out." in json.dumps(context["original_observation"])
        return response(body, "record_assessment", {
            "action": "escalate",
            "reasoning": "The captured event confirms a source timeout.",
            "confidence": "medium",
            "evidence_refs": ["context:original_observation"],
            "missing_evidence": [],
        })

    result = await AgentRunner(
        worker,
        transport=httpx.MockTransport(provider),
        settings=ModelSettings(api_key="test-key"),
        investigations=investigations,
    ).triage(event(), "incident-3")

    assert result.action == "escalate"
    assert result.investigation_status == "completed"
    assert len(requests) == 1
    assert investigations.evidence_reads == 0
    assert investigations.saved_assessment["document"]["evidence_refs"] == ["context:original_observation"]


@pytest.mark.asyncio
async def test_one_temporary_evidence_read_retry_does_not_force_escalation():
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)
    target = ActionTarget(
        airflow_instance="local",
        dag_id="crm_sync",
        run_id="run-1",
        task_id="extract_from_salesforce",
        observed_try_number=1,
    )
    event_with_target = event().model_copy(update={"target": target})
    reads = []
    log_reads = 0
    requests = []

    class Backend:
        async def inspect(self, kind, received_target, *, as_of, options):
            nonlocal log_reads
            reads.append(kind)
            if kind == "logs":
                log_reads += 1
            if kind == "logs" and log_reads == 1:
                raise httpx.ReadTimeout("temporary timeout")
            return {
                "source": "test-airflow",
                "observed_at": as_of.isoformat(),
                "available": False,
                "reason": "Optional task logs are unavailable.",
                "data": {"segments": []},
            }

    def provider(request):
        body = json.loads(request.content)
        requests.append(body)
        if len(requests) == 1:
            return response(body, "read_evidence", {"kind": "logs", "line_count": 3})
        tool_results = [message for message in body["messages"] if message.get("role") == "tool"]
        evidence = json.loads(tool_results[-1]["content"])
        return response(body, "record_assessment", {
            "action": "skip",
            "reasoning": "The optional log read failed. The event still supports skip.",
            "confidence": "low",
            "evidence_refs": [evidence["reference"], "context:original_observation"],
            "missing_evidence": [],
        })

    result = await AgentRunner(
        worker,
        Backend(),
        transport=httpx.MockTransport(provider),
        settings=ModelSettings(api_key="test-key"),
        investigations=investigations,
    ).triage(event_with_target, "incident-4")

    assert result.action == "skip"
    assert result.investigation_status == "completed"
    assert reads == ["task_state", "logs", "logs"]
    assert investigations.evidence_reads == 2
    assert len(requests) == 2


@pytest.mark.asyncio
async def test_resolution_uses_five_requests_and_hides_triage_conclusions():
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)
    requests = []
    target = ActionTarget(
        airflow_instance="local",
        dag_id="crm_sync",
        run_id="resolve-run",
        task_id="extract_from_salesforce",
        observed_try_number=2,
    )

    class Backend:
        def resolve_target(self, request):
            return target

        async def inspect(self, kind, received_target, *, as_of, options):
            return {
                "source": "test-airflow:" + kind,
                "observed_at": as_of.isoformat(),
                "available": True,
                "data": {"kind": kind, "value": "verified"},
            }

        def prepare_plan(self, request, incident_id, assessment):
            return RecoveryPlan(
                plan_id="plan-1",
                incident_id=incident_id,
                target=target,
                action="retry",
                proposed_action="retry",
                reasoning="The Python adapter keeps execution under approval.",
            )

    kinds = ["logs", "configuration", "schema", "task_state"]
    triage_fact = EvidenceItem(
        reference="evidence:logs:triage-original",
        source="airflow:logs",
        observed_at=datetime.now(timezone.utc),
        available=True,
        authority="verified",
        data={"line": "TRIAGE_FACT_ONLY"},
    )
    stale_catalog = EvidenceItem(
        reference="context:catalog",
        source="trusted-catalog",
        available=True,
        authority="verified",
        data={"pipeline_id": "STALE_TRIAGE_CATALOG"},
    )
    investigations.register_evidence("triage-investigation", triage_fact)
    investigations.register_evidence("triage-investigation", stale_catalog)
    investigations.assessments["triage-assessment"] = {"document": {
        "identity": {"assessment_id": "triage-assessment", "incident_id": "incident-5", "investigation_id": "triage-investigation", "call_id": "triage-call"},
        "agent": "triage",
        "evidence_refs": [triage_fact.reference, stale_catalog.reference],
        "reasoning": "TRIAGE_PRIVATE_CONCLUSION",
    }}

    def provider(request):
        body = json.loads(request.content)
        requests.append(body)
        if len(requests) == 1:
            context = json.loads(next(message["content"] for message in body["messages"] if message["role"] == "user"))
            assert context["catalog"]["pipeline_id"] == "pl_crm_sync"
            assert "TRIAGE_FACT_ONLY" in json.dumps(context["gathered_facts"])
            assert "STALE_TRIAGE_CATALOG" not in json.dumps(context)
        if len(requests) <= 4:
            return response(body, "read_evidence", {"kind": kinds[len(requests) - 1], "line_count": 3})
        tool_results = [message for message in body["messages"] if message.get("role") == "tool"]
        refs = [json.loads(message["content"])["reference"] for message in tool_results]
        return response(body, "record_assessment", {
            "action": "retry",
            "reasoning": "The evidence supports a safe recovery plan for review.",
            "confidence": "medium",
            "evidence_refs": refs,
            "missing_evidence": [],
        })

    prior_triage = TriageDecision(
        event_id="triage-event",
        action="skip",
        reasoning="TRIAGE_PRIVATE_CONCLUSION",
        confidence="high",
        evidence_refs=["evidence:logs:triage-original", "context:catalog"],
        incident_id="incident-5",
        investigation_id="triage-investigation",
        assessment_id="triage-assessment",
    )
    plan = await AgentRunner(
        worker,
        Backend(),
        transport=httpx.MockTransport(provider),
        settings=ModelSettings(api_key="test-key"),
        investigations=investigations,
    ).resolve(
        ResolveRequest(dag_id=target.dag_id, task_id=target.task_id, triage=prior_triage),
        "incident-5",
    )

    assert plan.action == "retry"
    assert len(requests) == 5
    assert investigations.model_requests == 5
    assert [tool["function"]["name"] for tool in requests[-1]["tools"]] == ["record_assessment"]
    assert "TRIAGE_PRIVATE_CONCLUSION" not in json.dumps([request["messages"] for request in requests])


@pytest.mark.asyncio
async def test_assess_resolution_accepts_server_supplied_review_context():
    investigations = FakeInvestigations()
    worker = FakeWorker(investigations)
    target = ActionTarget(
        airflow_instance="local",
        dag_id="crm_sync",
        run_id="resolve-review",
        task_id="extract_from_salesforce",
        observed_try_number=2,
    )
    requests = []

    class Backend:
        def resolve_target(self, request):
            return target

        async def inspect(self, kind, received_target, *, as_of, options):
            return {"source": "test-airflow:" + kind, "observed_at": as_of.isoformat(), "available": True, "data": {"state": "failed"}}

    def provider(request):
        body = json.loads(request.content)
        requests.append(body)
        return response(body, "record_assessment", {
            "action": "escalate",
            "reasoning": "The reviewer supplied new context for investigation.",
            "confidence": "low",
            "evidence_refs": ["context:original_observation"],
            "missing_evidence": [],
        })

    assessment = await AgentRunner(
        worker,
        Backend(),
        transport=httpx.MockTransport(provider),
        settings=ModelSettings(api_key="test-key"),
        investigations=investigations,
    ).assess_resolution(
        ResolveRequest(dag_id=target.dag_id, task_id=target.task_id, question="Review the failure."),
        "incident-review",
        request_id="resolve-again-1",
        reviewer_feedback="REVIEW_PRIVATE_FEEDBACK",
        previous_resolution={"action": "retry", "reasoning": "PRIOR_PRIVATE_ASSESSMENT"},
    )

    assert isinstance(assessment, AgentAssessment)
    assert assessment.assessment_id == investigations.saved_assessment["assessment_id"]
    assert "REVIEW_PRIVATE_FEEDBACK" in json.dumps(requests[0]["messages"])
    assert "PRIOR_PRIVATE_ASSESSMENT" in json.dumps(requests[0]["messages"])
