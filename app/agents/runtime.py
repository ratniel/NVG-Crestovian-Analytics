import asyncio
import json
import logging
from datetime import datetime, timezone
from decimal import Decimal, ROUND_UP
from typing import Literal
from uuid import uuid4

import httpx
from pydantic import BaseModel, ConfigDict, Field

from app.agents.context import AssessmentIdentity, EvidenceItem, StoredAssessment, build_initial_context, register_context_evidence, register_initial_evidence
from app.agents.tools import EvidenceTools
from app.config import RESOLUTION_READ_LIMIT, RESOLUTION_REQUEST_LIMIT, TRIAGE_READ_LIMIT, TRIAGE_REQUEST_LIMIT
from app.integrations.history import history_evidence
from app.domain.models import PipelineEvent, RecoveryPlan, ResolveRequest, TriageDecision
from app.agents.context import validate_assessment_reasoning
from app.integrations.model_provider import ModelSettings, function_calling_model, reported_cost, request_headers, request_options
from app.observability.tracing import observation, record_output, sanitized, start_model_span
from app.domain.policy import get_policy
from app.integrations.catalog import catalog_entry, pipeline_for_dag
from app.storage.investigations import InvestigationStore
from app.storage.worker import BudgetExceeded


MAX_PROVIDER_RESPONSE_BYTES = 131072


class AgentAssessment(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    action: Literal['retry', 'skip', 'escalate']
    reasoning: str = Field(min_length=1, max_length=4000)
    confidence: Literal['high', 'medium', 'low']
    cause: str | None = Field(default=None, max_length=1000)
    evidence_refs: list[str] = Field(min_length=1, max_length=32)
    missing_evidence: list[str] = Field(max_length=32)
    incident_id: str | None = None
    investigation_id: str | None = None
    assessment_id: str | None = None
    call_id: str | None = None
    investigation_status: Literal['completed', 'stopped'] = 'completed'
    target: dict | None = None
    stop_reason: str | None = None
    investigation_question: str | None = Field(default=None, max_length=1000)

class AgentSession:
    def __init__(self, runner, incident_id, agent, event, request_id=None):
        self.runner = runner
        self.worker = runner.worker
        self.settings = runner.settings
        self.incident_id = incident_id
        self.agent = agent
        self.event = event
        self.investigations = runner.investigations
        self.request_limit = TRIAGE_REQUEST_LIMIT if agent == 'triage' else RESOLUTION_REQUEST_LIMIT
        self.read_limit = TRIAGE_READ_LIMIT if agent == 'triage' else RESOLUTION_READ_LIMIT
        self.identity, self.created = self.investigations.create_or_get(
            incident_id=incident_id,
            agent=agent,
            request_id=request_id,
        )
        self.evidence = {}
        self.initial_state = {}
        self.final = None
        self.signatures = {}
        self.pending_spans = {}
        self.pending_status = {}
        self.active_call_id = None
        self.active_request_number = 0
        self.last_request_was_final = False
        self.remaining_reads = self.read_limit
        self.last_call_id = None
        self.last_trace_id = None
        self.last_span_id = None
        self.multiple_tool_calls = False
        self.executing_tool = False
        self.started_at = datetime.now(timezone.utc)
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

    def final_request_next(self):
        return self.active_request_number + 1 >= self.request_limit

    def reject_multiple_tool_calls(self, calls):
        self.multiple_tool_calls = True
        self.activity(
            'agent_tool_rejected',
            call_id=self.active_call_id,
            reason='One tool call is allowed in each provider response.',
            requested_tools=[
                call.get('function', {}).get('name', 'unknown')
                for call in calls
                if isinstance(call, dict)
            ],
        )

    def start(self):
        return {'started_at': self.started_at}

    def reserve_read(self):
        try:
            reservation = self.investigations.reserve_evidence_read(
                investigation_id=self.identity.investigation_id,
                read_id=uuid4().hex,
                read_limit=self.read_limit,
            )
        except Exception as error:
            if type(error).__name__ == 'RequestLimitExceeded':
                raise BudgetExceeded('The investigation evidence-read allowance is exhausted') from error
            raise
        self.remaining_reads = reservation['remaining']
        return reservation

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
        if message.get('role') == 'tool' and document.get('source') == 'airflow:task_state' and isinstance(document.get('data'), dict):
            baseline = getattr(self, 'initial_state', {})
            document['data'] = {
                key: {'same_as': 'context:fresh_state.data.' + key} if key in baseline and value == baseline[key] else value
                for key, value in document['data'].items()
            }
        cleaned['content'] = json.dumps(self.clean(document), ensure_ascii=False, separators=(',', ':'))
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
        encoded = json.dumps(body, ensure_ascii=False, separators=(',', ':')).encode()
        if len(encoded) > self.settings.max_input_bytes:
            raise BudgetExceeded('The bounded model context is exhausted')
        input_price, output_price, price_source = self.settings.prices()
        # UTF-8 bytes bound text tokens conservatively and include the tool schemas.
        maximum = (Decimal(self.settings.max_input_bytes) * input_price + Decimal(self.settings.max_output_tokens) * output_price) / Decimal(1000000)
        maximum = maximum.quantize(Decimal('0.00000001'), rounding=ROUND_UP)
        call_id = uuid4().hex
        reservation = self.worker.reserve_model_call(
            call_id,
            self.incident_id,
            self.agent,
            maximum,
            investigation_id=self.identity.investigation_id,
            request_limit=self.request_limit,
        )
        if not reservation['new_reservation']:
            raise BudgetExceeded('This provider request was already reserved')
        self.active_call_id = call_id
        self.last_call_id = call_id
        self.last_request_was_final = self.final_request_next()
        self.active_request_number += 1
        request.extensions['agent_call_id'] = call_id
        request.extensions['agent_price'] = (input_price, output_price, price_source)
        request.extensions['agent_maximum_cost'] = maximum
        request.extensions['agent_request_number'] = self.active_request_number
        request._content = encoded
        request.stream = httpx.ByteStream(encoded)
        request.headers['content-length'] = str(len(encoded))
        span = start_model_span(self.incident_id, self.agent, self.settings.model, body, self.secrets, investigation_id=self.identity.investigation_id, call_id=call_id)
        self.pending_spans[call_id] = span
        context = span.get_span_context()
        self.last_trace_id = format(context.trace_id, '032x')
        self.last_span_id = format(context.span_id, '016x')
        self.activity('agent_model_started', call_id=call_id, model=self.settings.model)

    async def after_response(self, response):
        request = response.request
        call_id = request.extensions['agent_call_id']
        chunks = []
        size = 0
        try:
            async for chunk in response.aiter_bytes():
                size += len(chunk)
                if size > MAX_PROVIDER_RESPONSE_BYTES:
                    self.pending_status[call_id] = 'response_too_large'
                    await response.aclose()
                    raise ValueError('Provider response exceeded its byte limit')
                chunks.append(chunk)
        except Exception:
            self.pending_status.setdefault(call_id, 'response_read_failed')
            await response.aclose()
            raise
        response._content = b''.join(chunks)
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
            if len(calls) > 1:
                self.multiple_tool_calls = True
                self.reject_multiple_tool_calls(calls)
            for call in calls:
                if not isinstance(call, dict):
                    continue
                tool_call_id = call.get('id')
                extra_content = call.get('extra_content')
                if isinstance(tool_call_id, str) and isinstance(extra_content, dict):
                    self.signatures[tool_call_id] = extra_content
        usage = document.get('usage')
        price_in, price_out, price_source = request.extensions['agent_price']
        record = {'http_status': response.status_code, 'model': self.settings.model, 'provider': self.settings.base_url, 'price_source': price_source, 'call_id': call_id, 'investigation_id': self.identity.investigation_id, 'trace_id': self.last_trace_id, 'span_id': self.last_span_id, 'reserved_cost': str(request.extensions['agent_maximum_cost']), 'usage_known': isinstance(usage, dict)}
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
        response_model = document.get('model')
        if isinstance(response_model, str) and 0 < len(response_model) <= 250:
            record['response_model'] = self.clean(response_model)
        record['actual_cost'] = None if actual_cost is None else str(actual_cost)
        self.worker.settle_model_call(call_id, actual_cost, self.clean(record))
        self.activity('agent_model_completed', call_id=call_id, usage=record)
        span = self.pending_spans.pop(call_id)
        self.pending_status.pop(call_id, None)
        try:
            if 'response_model' in record:
                span.set_attribute('llm.model_name', record['response_model'])
                span.set_attribute('llm.request.model', self.settings.model)
            record_output(span, {'http_status': response.status_code, 'usage': record, 'choices': self.clean(choices)}, self.secrets)
        finally:
            span.end()

    def close_pending(self):
        for call_id, span in self.pending_spans.items():
            status = self.pending_status.pop(call_id, 'no_response')
            usage = {'status': status, 'usage_known': False}
            self.worker.settle_model_call(call_id, usage=usage)
            record_output(span, usage)
            span.end()
        self.pending_spans.clear()

    def finish(self, **values):
        assessment = AgentAssessment.model_validate(values)
        validate_assessment_reasoning(assessment.reasoning, self.agent)
        if any(reference not in self.evidence for reference in assessment.evidence_refs):
            raise ValueError('The assessment refers to evidence that was not read')
        self.final = self.clean(assessment.model_dump())
        self.activity('agent_assessment', assessment=self.final)
        return AgentAssessment.model_validate(self.final)


class AgentRunner:
    def __init__(self, worker, backend=None, *, transport=None, resolver_transport=None, settings=None, investigations=None):
        self.worker = worker
        self.backend = backend
        self.transport = transport
        self.resolver_transport = resolver_transport
        self.settings = settings or ModelSettings.from_env()
        self.investigations = investigations or InvestigationStore(worker.store)

    async def triage(self, event, incident_id, background=False, request_id=None, persist=True):
        event = PipelineEvent.model_validate(event)
        base = dict(event_id=event.event_id)
        assessment = await self._run(event, incident_id, 'triage', request_id=request_id)
        if assessment.investigation_status != 'stopped' and catalog_entry(event.pipeline_id) is None:
            assessment = assessment.model_copy(update={
                'action': 'escalate',
                'reasoning': 'The affected pipeline is missing from the catalog. Review its policy.',
                'missing_evidence': list(dict.fromkeys(assessment.missing_evidence + ['catalog policy'])),
            })
        elif assessment.investigation_status != 'stopped' and get_policy(event.pipeline_type) is None:
            assessment = assessment.model_copy(update={
                'action': 'escalate',
                'reasoning': 'The pipeline type has no registered policy. Review it before recovery.',
                'missing_evidence': list(dict.fromkeys(assessment.missing_evidence + ['pipeline type policy'])),
            })
        elif assessment.investigation_status != 'stopped':
            policy = get_policy(event.pipeline_type)
            reason = policy.urgent_reason(event)
            if reason:
                assessment = assessment.model_copy(update={
                    'action': 'escalate',
                    'reasoning': 'Python policy requires escalation.',
                    'stop_reason': reason,
                })
            else:
                history = await history_evidence(event, self.backend)
                rule = policy.assessment_rule(event, catalog_entry(event.pipeline_id), history['data'], live=event.target is not None)
                if rule:
                    assessment = assessment.model_copy(update={
                        'action': rule[0],
                        'reasoning': assessment.reasoning,
                        'confidence': 'high',
                        'evidence_refs': list(dict.fromkeys(assessment.evidence_refs + ['context:catalog'])),
                    })
                if event.target is not None and event.pipeline_id == 'pl_web_analytics':
                    self.worker.record_activity(incident_id, {'kind': 'policy_history', 'evidence': history})
        validate_assessment_reasoning(assessment.reasoning, 'triage')
        registered = {item.reference for item in self.investigations.evidence_for(assessment.investigation_id)}
        invalid = [reference for reference in assessment.evidence_refs if reference not in registered]
        if invalid:
            assessment = assessment.model_copy(update={
                'action': 'escalate',
                'confidence': 'low',
                'evidence_refs': [reference for reference in assessment.evidence_refs if reference in registered],
                'missing_evidence': list(dict.fromkeys(assessment.missing_evidence + ['unregistered evidence reference'])),
            })
        if persist:
            self.persist_assessment(assessment, 'triage')
        return TriageDecision(**base, **assessment.model_dump())

    async def _run(self, event, incident_id, agent, request_id=None, initial_context=None):
        session = AgentSession(self, incident_id, agent, event, request_id=request_id)
        try:
            if not session.created:
                prior = self.saved_assessment(session)
                if prior is not None:
                    return prior
                return self.stopped(session, 'An earlier delivery owns this investigation request.')
            self.settings.prices()
            limits = session.start()
            remaining = self.settings.timeout - (datetime.now(timezone.utc) - limits['started_at']).total_seconds()
            context = initial_context or await self.initial_context(session)
            register_context_evidence(self.investigations, context)
            session.evidence = {
                item.reference: item.model_dump(mode='json')
                for item in self.investigations.evidence_for(session.identity.investigation_id)
            }
            evidence_tools = EvidenceTools(session)
            tools = evidence_tools.function_tools()
            context_document = context.model_dump(mode='json')
            session.initial_state = (context_document.get('fresh_state') or {}).get('data', {})
            context_document['remaining_evidence_reads'] = session.read_limit
            async with httpx.AsyncClient(transport=self.transport, event_hooks={'request': [session.before_request], 'response': [session.after_response]}, timeout=min(45, remaining), follow_redirects=False) as client:
                with observation(agent + '.investigation', 'AGENT', incident_id, agent, context_document, session.secrets, investigation_id=session.identity.investigation_id) as span:
                    request_headers(self.settings)
                    llm = function_calling_model(self.settings, client)
                    if agent == 'triage':
                        from app.agents.triage_agent import build_triage_agent

                        function_agent = build_triage_agent(llm, tools, session, timeout=min(45, remaining))
                    else:
                        from app.agents.resolve_agent import build_resolve_agent

                        function_agent = build_resolve_agent(llm, tools, session, timeout=min(45, remaining))
                    await asyncio.wait_for(
                        function_agent.run(
                            user_msg=json.dumps(context_document, ensure_ascii=False),
                            max_iterations=session.request_limit + 1,
                            early_stopping_method='force',
                        ),
                        timeout=max(0.1, remaining),
                    )
                    if session.final is None:
                        return self.stopped(session, 'The model request allowance ended before a valid assessment.')
                    assessment = self.completed(session)
                    record_output(span, {'assessment': assessment.model_dump()}, session.secrets)
                    return assessment
        except Exception as error:
            if isinstance(error, BudgetExceeded):
                reason = str(error)
            elif isinstance(error, json.JSONDecodeError):
                reason = str(error)
            elif hasattr(error, 'errors'):
                reason = json.dumps([
                    {'type': item.get('type'), 'loc': item.get('loc'), 'msg': item.get('msg')}
                    for item in error.errors(include_input=False)
                ])
            else:
                reason = type(error).__name__ + ': ' + str(error)
            response = getattr(error, 'response', None)
            if response is not None:
                reason = 'Provider returned HTTP ' + str(response.status_code) + '.'
            logging.getLogger(__name__).error(
                'Agent run failed agent=%s incident_id=%s error_type=%s detail=%s',
                agent,
                incident_id,
                type(error).__name__,
                session.clean(reason)[:1200],
            )
            return self.stopped(session, reason)
        finally:
            session.close_pending()

    def saved_assessment(self, session):
        try:
            incident = self.worker.get_incident(session.incident_id)
        except KeyError:
            return None
        for activity in reversed(incident.get('activity', [])):
            if activity.get('kind') != 'agent_assessment_saved':
                continue
            if activity.get('investigation_id') != session.identity.investigation_id:
                continue
            stored = self.investigations.assessment(activity['assessment_id']).get('document')
            if not isinstance(stored, dict) or not isinstance(stored.get('identity'), dict):
                return None
            identity = stored['identity']
            return AgentAssessment.model_validate({
                **{key: value for key, value in stored.items() if key not in {'identity', 'agent'}},
                **identity,
                'target': stored.get('target') or None,
            })
        return None

    async def initial_context(self, session):
        event = session.event
        catalog = catalog_entry(event.pipeline_id)
        history = await history_evidence(event, self.backend)
        fresh_state = None
        configuration = {}
        initial_evidence = []
        if session.agent == 'resolve' and event.target is not None and event.target.dag_id == 'web_analytics' and self.backend is not None:
            try:
                setting = await self.backend.inspect('configuration', event.target, as_of=event.timestamp, options={})
                if setting.get('available'):
                    configuration = setting.get('data')
                else:
                    configuration = {'web_analytics_user_column': {'available': False, 'error': 'The configuration read failed.'}}
            except Exception:
                configuration = {'web_analytics_user_column': {'available': False, 'error': 'The configuration read failed.'}}
        if event.target is not None and self.backend is not None:
            try:
                fresh_state = await self.backend.inspect(
                    'task_state',
                    event.target,
                    as_of=event.timestamp,
                    options={},
                )
            except Exception as error:
                initial_evidence.append(register_initial_evidence(
                    reference='initial:task-state:' + event.event_id,
                    source='airflow:task_state',
                    data=None,
                    observed_at=datetime.now(timezone.utc),
                    authority='verified',
                    available=False,
                    error=type(error).__name__ + ': fresh task state is unavailable',
                ))
        if fresh_state is None and not any(item.reference == 'initial:task-state:' + event.event_id for item in initial_evidence):
            initial_evidence.append(register_initial_evidence(
                reference='initial:task-state:' + event.event_id,
                source='airflow:task_state',
                data=None,
                observed_at=None,
                authority='verified',
                available=False,
                error='An exact target is not available',
            ))
        history_data = None
        if history.get('available'):
            history_data = [
                {**run, 'source': history.get('source'), 'observed_at': history.get('observed_at')}
                for run in history.get('data', [])
            ]
        if not history.get('available'):
            initial_evidence.append(register_initial_evidence(
                reference='initial:run-history:' + event.event_id,
                source=history.get('source', 'pipeline-run-history'),
                data=None,
                observed_at=history.get('observed_at'),
                authority='sample' if str(history.get('source', '')).startswith('sample-data:') else 'verified',
                available=False,
                error=history.get('reason', 'Earlier completed runs are unavailable'),
            ))
        return build_initial_context(
            identity=session.identity,
            target=event.target,
            catalog=catalog,
            original_observation=event.model_dump(mode='json', exclude={'attempt_history', 'metadata'}),
            attempt_history=None if event.attempt_history is None else [attempt.model_dump(mode='json') for attempt in event.attempt_history],
            prior_run_history=history_data,
            fresh_state=fresh_state,
            configuration=configuration,
            remaining_requests=session.request_limit,
            evidence=initial_evidence,
            investigation_question=event.metadata.get('question') if session.agent == 'resolve' and event.metadata else None,
            gathered_facts=event.metadata.get('gathered_facts') if session.agent == 'resolve' and event.metadata else None,
            reviewer_feedback=event.metadata.get('reviewer_feedback') if session.agent == 'resolve' and event.metadata else None,
            previous_resolution=event.metadata.get('previous_resolution') if session.agent == 'resolve' and event.metadata else None,
        )

    def completed(self, session):
        assessment_id = uuid4().hex
        target = session.event.target.model_dump(mode='json') if session.event.target else None
        result = AgentAssessment.model_validate({
            **session.final,
            'incident_id': session.incident_id,
            'investigation_id': session.identity.investigation_id,
            'assessment_id': assessment_id,
            'call_id': session.last_call_id,
            'investigation_status': 'completed',
            'target': target,
        })
        return result

    def stopped(self, session, reason):
        assessment_id = uuid4().hex
        references = list(session.evidence) or ['event:' + session.event.event_id]
        target = session.event.target.model_dump(mode='json') if session.event.target else None
        safe_reason = session.clean(str(reason))[:500]
        result = AgentAssessment(
            action='escalate',
            reasoning='The investigation stopped before a valid assessment.',
            confidence='low',
            evidence_refs=references[:32],
            missing_evidence=['validated agent assessment'],
            incident_id=session.incident_id,
            investigation_id=session.identity.investigation_id,
            assessment_id=assessment_id,
            call_id=session.last_call_id,
            investigation_status='stopped',
            target=target,
            stop_reason=safe_reason,
        )
        return result

    def persist_assessment(self, assessment, agent):
        document = self.stored_assessment_document(assessment, agent)
        self.investigations.save_assessment(
            incident_id=assessment.incident_id,
            investigation_id=assessment.investigation_id,
            assessment_id=assessment.assessment_id,
            call_id=assessment.call_id,
            document=document,
            status=assessment.investigation_status,
        )
        if hasattr(self.worker, 'record_activity'):
            self.worker.record_activity(assessment.incident_id, {
                'kind': 'agent_assessment_saved',
                'investigation_id': assessment.investigation_id,
                'assessment_id': assessment.assessment_id,
                'call_id': assessment.call_id,
            })
        return document

    @staticmethod
    def stored_assessment_document(assessment, agent):
        target = assessment.target
        if hasattr(target, 'model_dump'):
            target = target.model_dump(mode='json')
        stored = StoredAssessment(
            identity=AssessmentIdentity(
                assessment_id=assessment.assessment_id,
                incident_id=assessment.incident_id,
                investigation_id=assessment.investigation_id,
                call_id=assessment.call_id,
            ),
            agent=agent,
            target=target or {},
            investigation_status=assessment.investigation_status or 'completed',
            action=assessment.action,
            reasoning=assessment.reasoning,
            confidence=assessment.confidence,
            cause=assessment.cause,
            evidence_refs=assessment.evidence_refs,
            missing_evidence=assessment.missing_evidence,
            investigation_question=assessment.investigation_question,
            stop_reason=assessment.stop_reason,
        )
        return stored.model_dump(mode='json')

    def triage_facts(self, request, incident_id):
        triage = request.triage
        if triage is None or not triage.assessment_id or not triage.investigation_id:
            return []
        try:
            document = self.investigations.assessment(triage.assessment_id).get('document')
        except KeyError:
            return []
        identity = document.get('identity') if isinstance(document, dict) else None
        if (
            not isinstance(identity, dict)
            or document.get('agent') != 'triage'
            or identity.get('assessment_id') != triage.assessment_id
            or identity.get('incident_id') != incident_id
            or identity.get('investigation_id') != triage.investigation_id
        ):
            return []
        cited = set(document.get('evidence_refs', []))
        return [
            item
            for item in self.investigations.evidence_for(triage.investigation_id)
            if item.reference in cited and item.reference.startswith('evidence:')
        ]

    async def resolve(self, request, incident_id, request_id=None, initial_context=None):
        request, event, policy, assessment = await self._resolve_assessment(
            request,
            incident_id,
            request_id=request_id,
            initial_context=initial_context,
        )
        plan = await asyncio.to_thread(self.backend.prepare_plan, request, incident_id, assessment)
        plan = RecoveryPlan.model_validate(plan)
        if plan.incident_id != incident_id or plan.target.task_key() != request.target.task_key():
            raise ValueError('The backend plan does not match the selected incident and target')
        if assessment.action != 'retry' or assessment.missing_evidence:
            missing = list(dict.fromkeys(plan.missing_evidence + assessment.missing_evidence))
            plan = plan.model_copy(update={'action': 'escalate', 'executable': False, 'reasoning': assessment.reasoning, 'missing_evidence': missing})
        error = policy.plan_error(plan) if plan.executable else None
        if error:
            plan = plan.model_copy(update={'action': 'escalate', 'executable': False, 'reasoning': error})
        return plan

    async def assess_resolution(self, request, incident_id, request_id=None, initial_context=None, reviewer_feedback=None, previous_resolution=None, gathered_facts=None):
        """Return and store the bounded resolution assessment before plan creation."""
        _, _, _, assessment = await self._resolve_assessment(
            request,
            incident_id,
            request_id=request_id,
            initial_context=initial_context,
            reviewer_feedback=reviewer_feedback,
            previous_resolution=previous_resolution,
            gathered_facts=gathered_facts,
        )
        return assessment

    async def _resolve_assessment(self, request, incident_id, request_id=None, initial_context=None, reviewer_feedback=None, previous_resolution=None, gathered_facts=None):
        request = ResolveRequest.model_validate(request)
        if self.backend is None:
            raise ValueError('A live evidence backend is required for resolution evidence')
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
        from app.workflows.events import AirflowWorker

        incident = await asyncio.to_thread(self.worker.get_incident, incident_id)
        original = None
        if incident.get('events'):
            original = AirflowWorker(self.worker, None).incident_event(incident)
            if original.target is None or original.target.task_key() != target.task_key():
                raise ValueError('The captured failure does not match the resolution target')
        attempts = request.attempt_history
        if attempts is None and original is not None:
            attempts = original.attempt_history
        event = PipelineEvent(
            event_id='resolve:' + incident_id,
            pipeline_id=pipeline_id,
            pipeline_type=request.pipeline_type,
            timestamp=original.timestamp if original else datetime.now(timezone.utc),
            status=original.status if original else 'failed',
            error_code=original.error_code if original else None,
            error_message=original.error_message if original else None,
            rows_processed=original.rows_processed if original else None,
            rows_expected=original.rows_expected if original else None,
            target=target,
            attempt_history=attempts,
            metadata={
                'question': request.question,
                'gathered_facts': [
                    item.model_dump(mode='json') if hasattr(item, 'model_dump') else item
                    for item in (self.triage_facts(request, incident_id) if gathered_facts is None else gathered_facts)
                ],
                'reviewer_feedback': reviewer_feedback,
                'previous_resolution': previous_resolution,
            },
        )
        policy = get_policy(event.pipeline_type)
        if policy is None:
            raise ValueError('Unknown pipeline type')
        assessment = await self._run(event, incident_id, 'resolve', request_id=request_id, initial_context=initial_context)
        self.persist_assessment(assessment, 'resolve')
        return request, event, policy, assessment
