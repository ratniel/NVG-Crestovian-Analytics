import asyncio
import json
import logging
from datetime import datetime, timezone
from decimal import Decimal, ROUND_UP
from typing import Literal
from uuid import uuid4

import httpx
from pydantic import BaseModel, ConfigDict, Field

from app.config import RESOLUTION_READ_LIMIT, RESOLUTION_REQUEST_LIMIT, TRIAGE_READ_LIMIT, TRIAGE_REQUEST_LIMIT
from app.integrations.history import history_evidence
from app.domain.models import PipelineEvent, RecoveryPlan, ResolveRequest, TriageDecision
from app.agents.context import validate_assessment_reasoning
from app.integrations.model_provider import ModelSettings, create_llm, reported_cost, request_options
from app.observability.tracing import observation, record_output, sanitized, start_model_span
from app.domain.policy import get_policy
from app.integrations.catalog import catalog_entry, pipeline_for_dag
from app.storage.worker import BudgetExceeded


class AgentAssessment(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    action: Literal['retry', 'skip', 'escalate']
    reasoning: str = Field(min_length=1, max_length=4000)
    confidence: Literal['high', 'medium', 'low']
    cause: str | None = Field(default=None, max_length=1000)
    evidence_refs: list[str] = Field(min_length=1, max_length=32)
    missing_evidence: list[str] = Field(max_length=32)


class AgentSession:
    def __init__(self, runner, incident_id, agent, event):
        self.runner = runner
        self.worker = runner.worker
        self.settings = runner.settings
        self.incident_id = incident_id
        self.agent = agent
        self.event = event
        self.evidence = {}
        self.final = None
        self.signatures = {}
        self.pending_spans = {}
        self.limit_error = None
        self.secrets = (self.settings.api_key,)
        try:
            self.worker.get_incident(incident_id)
            self.has_incident = True
        except KeyError:
            self.has_incident = False

    def activity(self, kind, **details):
        if self.has_incident:
            document = self.clean({'kind': kind, 'agent': self.agent, **details})
            self.worker.record_activity(self.incident_id, document)

    def step(self, kind='start'):
        if self.limit_error:
            raise BudgetExceeded(self.limit_error)
        try:
            agent_request_limit = TRIAGE_REQUEST_LIMIT if self.agent == 'triage' else RESOLUTION_REQUEST_LIMIT
            agent_read_limit = TRIAGE_READ_LIMIT if self.agent == 'triage' else RESOLUTION_READ_LIMIT
            request_limit = min(agent_request_limit, self.settings.model_limit)
            read_limit = min(agent_read_limit, self.settings.tool_limit)
            return self.worker.reserve_agent_step(self.incident_id, self.agent, kind, model_limit=request_limit, tool_limit=read_limit, timeout=self.settings.timeout)
        except BudgetExceeded as error:
            self.limit_error = str(error)
            raise

    def clean(self, value):
        return sanitized(value, self.secrets)

    def clean_message(self, message):
        content = message.get('content')
        if not isinstance(content, str):
            return self.clean(message)
        try:
            document = json.loads(content)
        except ValueError:
            return self.clean(message)
        # Clean JSON values before encoding so credentials cannot change field names.
        cleaned = self.clean({key: value for key, value in message.items() if key != 'content'})
        cleaned['content'] = json.dumps(self.clean(document), ensure_ascii=False)
        return cleaned

    async def before_request(self, request):
        expected_url = self.settings.base_url.rstrip('/') + '/chat/completions'
        if str(request.url) != expected_url:
            raise ValueError('Unexpected provider request target')
        body = json.loads(request.content)
        body.update(request_options(self.settings))
        if body.get('model') != self.settings.model or body.get('stream') is True:
            raise ValueError('Unexpected model or streaming request')
        output_limit = body.get('max_tokens', body.get('max_completion_tokens'))
        if not isinstance(output_limit, int) or not 0 < output_limit <= self.settings.max_output_tokens:
            raise ValueError('The provider output-token limit is missing or excessive')
        body['messages'] = [self.clean_message(message) for message in body['messages']]
        for message in body['messages']:
            for call in message.get('tool_calls', []):
                if call.get('id') in self.signatures:
                    call['extra_content'] = self.signatures[call['id']]
        encoded = json.dumps(body, ensure_ascii=False).encode()
        if len(encoded) > self.settings.max_input_bytes:
            raise BudgetExceeded('The bounded model context is exhausted')
        input_price, output_price, price_source = self.settings.prices()
        # UTF-8 bytes bound text tokens conservatively and include the tool schemas.
        maximum = (Decimal(self.settings.max_input_bytes) * input_price + Decimal(self.settings.max_output_tokens) * output_price) / Decimal(1000000)
        maximum = maximum.quantize(Decimal('0.00000001'), rounding=ROUND_UP)
        self.step('model')
        call_id = uuid4().hex
        reservation = self.worker.reserve_model_call(call_id, self.incident_id, self.agent, maximum)
        if not reservation['new_reservation']:
            raise BudgetExceeded('This provider request was already reserved')
        request.extensions['agent_call_id'] = call_id
        request.extensions['agent_price'] = (input_price, output_price, price_source)
        request._content = encoded
        request.stream = httpx.ByteStream(encoded)
        request.headers['content-length'] = str(len(encoded))
        self.pending_spans[call_id] = start_model_span(self.incident_id, self.agent, self.settings.model, body['messages'], self.secrets)
        self.activity('agent_model_started', call_id=call_id, model=self.settings.model)

    async def after_response(self, response):
        await response.aread()
        request = response.request
        call_id = request.extensions['agent_call_id']
        try:
            document = response.json()
        except ValueError:
            document = {}
        if not isinstance(document, dict):
            document = {}
        choices = document.get('choices')
        if not isinstance(choices, list):
            choices = []
        for choice in choices:
            if not isinstance(choice, dict):
                continue
            message = choice.get('message')
            if not isinstance(message, dict):
                continue
            calls = message.get('tool_calls')
            if not isinstance(calls, list):
                continue
            for call in calls:
                if not isinstance(call, dict):
                    continue
                tool_call_id = call.get('id')
                extra_content = call.get('extra_content')
                if isinstance(tool_call_id, str) and isinstance(extra_content, dict):
                    self.signatures[tool_call_id] = extra_content
        usage = document.get('usage')
        price_in, price_out, price_source = request.extensions['agent_price']
        record = {'http_status': response.status_code, 'model': self.settings.model, 'provider': self.settings.base_url, 'price_source': price_source}
        actual_cost = None
        if isinstance(usage, dict):
            actual_cost = reported_cost(self.settings, usage)
            for name, value in usage.items():
                if name not in record:
                    record[name] = value
            prompt = usage.get('prompt_tokens')
            output = usage.get('completion_tokens')
            total = usage.get('total_tokens')
            if all(type(value) is int and value >= 0 for value in (prompt, output, total)):
                record['unexplained_tokens'] = max(0, total - prompt - output)
                billable_output = max(output, total - prompt)
                record['conservative_output_tokens'] = billable_output
                if actual_cost is None:
                    actual_cost = (Decimal(prompt) * price_in + Decimal(billable_output) * price_out) / Decimal(1000000)
                    actual_cost = actual_cost.quantize(Decimal('0.00000001'), rounding=ROUND_UP)
        self.worker.settle_model_call(call_id, actual_cost, self.clean(record))
        self.activity('agent_model_completed', call_id=call_id, usage=record)
        span = self.pending_spans.pop(call_id)
        try:
            record_output(span, {'http_status': response.status_code, 'usage': record, 'choices': self.clean(choices)}, self.secrets)
        finally:
            span.end()

    def close_pending(self):
        for call_id, span in self.pending_spans.items():
            self.worker.settle_model_call(call_id, usage={'status': 'no_response', 'usage_known': False})
            record_output(span, {'status': 'no_response', 'usage_known': False})
            span.end()
        self.pending_spans.clear()

    def finish(self, **values):
        self.step()
        assessment = AgentAssessment.model_validate(values)
        validate_assessment_reasoning(assessment.reasoning, self.agent)
        if any(reference not in self.evidence for reference in assessment.evidence_refs):
            raise ValueError('The assessment refers to evidence that was not read')
        unavailable = [reference for reference in assessment.evidence_refs if self.evidence[reference].get('available') is False]
        if unavailable and not assessment.missing_evidence:
            assessment = assessment.model_copy(update={'action': 'escalate', 'confidence': 'low', 'missing_evidence': unavailable})
        if assessment.missing_evidence and assessment.action != 'escalate':
            assessment = assessment.model_copy(update={'action': 'escalate', 'confidence': 'low'})
        self.final = self.clean(assessment.model_dump())
        self.activity('agent_assessment', assessment=self.final)
        return AgentAssessment.model_validate(self.final)


class AgentRunner:
    def __init__(self, worker, backend=None, *, transport=None, resolver_transport=None, settings=None):
        self.worker = worker
        self.backend = backend
        self.transport = transport
        self.resolver_transport = resolver_transport
        self.settings = settings or ModelSettings.from_env()

    async def triage(self, event, incident_id, background=False):
        event = PipelineEvent.model_validate(event)
        base = dict(event_id=event.event_id, incident_id=incident_id, target=event.target)
        assessment = await self._run(event, incident_id, 'triage', background)
        if catalog_entry(event.pipeline_id) is None:
            assessment = assessment.model_copy(update={
                'action': 'escalate',
                'reasoning': 'Unknown pipeline. ' + assessment.reasoning,
                'missing_evidence': list(dict.fromkeys(assessment.missing_evidence + ['catalog policy'])),
            })
            return TriageDecision(**base, **assessment.model_dump())
        policy = get_policy(event.pipeline_type)
        if policy is None:
            assessment = assessment.model_copy(update={
                'action': 'escalate',
                'reasoning': 'Unknown pipeline type. ' + assessment.reasoning,
                'missing_evidence': list(dict.fromkeys(assessment.missing_evidence + ['pipeline type policy'])),
            })
            return TriageDecision(**base, **assessment.model_dump())
        reason = policy.urgent_reason(event)
        if reason:
            assessment = assessment.model_copy(update={
                'action': 'escalate',
                'reasoning': reason + ' Model assessment: ' + assessment.reasoning,
            })
            return TriageDecision(**base, **assessment.model_dump())
        history = await history_evidence(event, self.backend)
        rule = policy.assessment_rule(event, catalog_entry(event.pipeline_id), history['data'], live=event.target is not None)
        live_web = event.target is not None and event.pipeline_id == 'pl_web_analytics'
        if rule and not live_web:
            assessment = assessment.model_copy(update={
                'action': rule[0],
                'reasoning': rule[1] + ' Model assessment: ' + assessment.reasoning,
                'confidence': 'high',
                'evidence_refs': list(dict.fromkeys(assessment.evidence_refs + ['catalog:' + event.pipeline_id])),
            })
        if live_web:
            self.worker.record_activity(incident_id, {'kind': 'policy_history', 'evidence': history})
            if rule:
                assessment = assessment.model_copy(update={'action': rule[0], 'reasoning': assessment.reasoning + ' ' + rule[1]})
        return TriageDecision(**base, **assessment.model_dump())

    async def _run(self, event, incident_id, agent, background=False):
        from app.agents.tools import EvidenceTools
        from app.agents.triage_agent import build_triage_agent
        from app.agents.resolve_agent import build_resolve_agent

        session = AgentSession(self, incident_id, agent, event)
        try:
            self.settings.prices()
            limits = session.step()
            remaining = self.settings.timeout - (datetime.now(timezone.utc) - limits['started_at']).total_seconds()
            async with httpx.AsyncClient(transport=self.transport, event_hooks={'request': [session.before_request], 'response': [session.after_response]}, timeout=min(45, remaining), follow_redirects=False) as client:
                llm = create_llm(self.settings, client, min(45, remaining))
                tools = EvidenceTools(session).build(background=background)
                build = build_triage_agent if agent == 'triage' else build_resolve_agent
                function_agent = build(llm, tools, remaining)
                inputs = session.clean(event.model_dump(mode='json'))
                with observation(agent + '.investigation', 'AGENT', incident_id, agent, inputs, session.secrets) as span:
                    output = await asyncio.wait_for(function_agent.run(user_msg=json.dumps(inputs)), timeout=remaining)
                    if session.final is None:
                        raise ValueError('The model did not call the typed final assessment tool')
                    assessment = AgentAssessment.model_validate(output.raw)
                    record_output(span, assessment.model_dump(), session.secrets)
                    return assessment
        except Exception as error:
            reason = str(error) if isinstance(error, BudgetExceeded) else type(error).__name__
            response = getattr(error, 'response', None)
            if response is not None:
                try:
                    provider_detail = response.json()
                except ValueError:
                    provider_detail = response.text[:1000]
                detail = json.dumps(session.clean(provider_detail), ensure_ascii=False)[:1000]
                reason = 'HTTP ' + str(response.status_code) + ': ' + detail
            logging.getLogger(__name__).error(
                'Agent run failed agent=%s incident_id=%s error_type=%s detail=%s',
                agent,
                incident_id,
                type(error).__name__,
                session.clean(reason)[:1200],
            )
            references = list(session.evidence)
            return AgentAssessment(action='escalate', reasoning='Investigation stopped: ' + reason, confidence='low', evidence_refs=references or ['event:' + event.event_id], missing_evidence=['validated agent assessment'])
        finally:
            session.close_pending()

    async def resolve(self, request, incident_id):
        request = ResolveRequest.model_validate(request)
        if self.backend is None:
            raise ValueError('A live evidence backend is required to prepare a plan')
        target = await asyncio.to_thread(self.backend.resolve_target, request)
        request = request.model_copy(update={'target': target})
        pipeline_id = request.pipeline_id or pipeline_for_dag(request.dag_id)
        if pipeline_id is None:
            raise ValueError('Unknown pipeline')
        expected_pipeline = pipeline_for_dag(request.dag_id)
        if expected_pipeline != pipeline_id:
            raise ValueError('The pipeline ID does not match the DAG catalog')
        catalog = catalog_entry(pipeline_id)
        if 'pipeline_type' in request.model_fields_set and request.pipeline_type != catalog['type']:
            raise ValueError('The pipeline type does not match the DAG catalog')
        request = request.model_copy(update={'pipeline_type': catalog['type'], 'pipeline_id': pipeline_id})
        event = PipelineEvent(event_id='resolve:' + incident_id, pipeline_id=pipeline_id, pipeline_type=request.pipeline_type, timestamp=datetime.now(timezone.utc), status='failed', target=target, attempt_history=request.attempt_history, metadata={'question': request.question, 'triage': request.triage.model_dump(mode='json') if request.triage else None})
        policy = get_policy(event.pipeline_type)
        if policy is None:
            raise ValueError('Unknown pipeline type')
        assessment = await self._run(event, incident_id, 'resolve')
        plan = await asyncio.to_thread(self.backend.prepare_plan, request, incident_id, assessment)
        plan = RecoveryPlan.model_validate(plan)
        if plan.incident_id != incident_id or plan.target.task_key() != target.task_key():
            raise ValueError('The backend plan does not match the selected incident and target')
        if assessment.action != 'retry' or assessment.missing_evidence:
            missing = list(dict.fromkeys(plan.missing_evidence + assessment.missing_evidence))
            plan = plan.model_copy(update={'action': 'escalate', 'executable': False, 'reasoning': assessment.reasoning, 'missing_evidence': missing})
        error = policy.plan_error(plan) if plan.executable else None
        if error:
            plan = plan.model_copy(update={'action': 'escalate', 'executable': False, 'reasoning': error})
        return plan
