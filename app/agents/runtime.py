import asyncio
import json
import logging
from datetime import datetime, timezone
from decimal import Decimal, ROUND_UP
from pathlib import Path
from typing import Literal
from uuid import uuid4

import httpx
from pydantic import BaseModel, ConfigDict, Field

from app.agents.context import AssessmentIdentity, EvidenceItem, StoredAssessment, build_initial_context, register_context_evidence, register_initial_evidence
from app.agents.tools import EvidenceRead, EvidenceTools, TriageEvidenceRead
from app.config import RESOLUTION_READ_LIMIT, RESOLUTION_REQUEST_LIMIT, TRIAGE_READ_LIMIT, TRIAGE_REQUEST_LIMIT
from app.integrations.history import history_evidence
from app.domain.models import PipelineEvent, RecoveryPlan, ResolveRequest, TriageDecision
from app.agents.context import validate_assessment_reasoning
from app.integrations.model_provider import ModelSettings, reported_cost, request_headers, request_options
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
        self.final = None
        self.signatures = {}
        self.pending_spans = {}
        self.pending_status = {}
        self.active_call_id = None
        self.active_request_number = 0
        self.remaining_reads = self.read_limit
        self.last_call_id = None
        self.last_trace_id = None
        self.last_span_id = None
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
        record['actual_cost'] = None if actual_cost is None else str(actual_cost)
        self.worker.settle_model_call(call_id, actual_cost, self.clean(record))
        self.activity('agent_model_completed', call_id=call_id, usage=record)
        span = self.pending_spans.pop(call_id)
        self.pending_status.pop(call_id, None)
        try:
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
        if catalog_entry(event.pipeline_id) is None:
            assessment = assessment.model_copy(update={
                'action': 'escalate',
                'reasoning': 'The affected pipeline is missing from the catalog. Review its policy.',
                'missing_evidence': list(dict.fromkeys(assessment.missing_evidence + ['catalog policy'])),
            })
        elif get_policy(event.pipeline_type) is None:
            assessment = assessment.model_copy(update={
                'action': 'escalate',
                'reasoning': 'The pipeline type has no registered policy. Review it before recovery.',
                'missing_evidence': list(dict.fromkeys(assessment.missing_evidence + ['pipeline type policy'])),
            })
        else:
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
            tools = EvidenceTools(session)
            context_document = context.model_dump(mode='json')
            context_document['remaining_evidence_reads'] = session.read_limit
            messages = [
                {'role': 'system', 'content': self.prompt(agent)},
                {'role': 'user', 'content': json.dumps(context_document, ensure_ascii=False)},
            ]
            async with httpx.AsyncClient(transport=self.transport, event_hooks={'request': [session.before_request], 'response': [session.after_response]}, timeout=min(45, remaining), follow_redirects=False) as client:
                with observation(agent + '.investigation', 'AGENT', incident_id, agent, context_document, session.secrets, investigation_id=session.identity.investigation_id) as span:
                    while session.active_request_number < session.request_limit:
                        final_request = session.active_request_number + 1 == session.request_limit
                        body = {
                            'model': self.settings.model,
                            'messages': messages,
                            'tools': tools.definitions(final_only=final_request),
                            'tool_choice': 'required',
                            'max_tokens': self.settings.max_output_tokens,
                            'temperature': 0,
                            'stream': False,
                        }
                        request = client.build_request(
                            'POST',
                            self.settings.base_url.rstrip('/') + '/chat/completions',
                            headers=request_headers(self.settings),
                            json=body,
                        )
                        response = await asyncio.wait_for(
                            client.send(request, stream=True),
                            timeout=max(0.1, remaining),
                        )
                        remaining = self.settings.timeout - (datetime.now(timezone.utc) - limits['started_at']).total_seconds()
                        response.raise_for_status()
                        message = self.response_message(response)
                        if message is None:
                            return self.stopped(session, 'The provider response did not contain one valid choice.')
                        messages.append(message)
                        calls = message.get('tool_calls')
                        if not isinstance(calls, list) or len(calls) == 0:
                            return self.stopped(session, 'The provider response did not request a permitted tool.')
                        if len(calls) != 1:
                            self.reject_tool_response(session, calls, 'One tool call is allowed in each provider response.')
                            for rejected in calls:
                                if isinstance(rejected, dict) and isinstance(rejected.get('id'), str):
                                    messages.append({'role': 'tool', 'tool_call_id': rejected['id'], 'content': self.rejected_tool_result(session, 'One tool call is allowed in each response.')})
                            if session.active_request_number >= session.request_limit:
                                return self.stopped(session, 'The final provider response did not record an assessment.')
                            continue
                        call = calls[0]
                        result = await self.run_tool(session, tools, call, final_request)
                        messages.append({'role': 'tool', 'tool_call_id': call['id'], 'name': call['function']['name'], 'content': result})
                        if session.final is not None:
                            assessment = self.completed(session)
                            record_output(span, assessment.model_dump(), session.secrets)
                            return assessment
                    return self.stopped(session, 'The model request allowance ended before a valid assessment.')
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
                reason = type(error).__name__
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
        initial_evidence = []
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
            remaining_requests=session.request_limit,
            evidence=initial_evidence,
            investigation_question=event.metadata.get('question') if session.agent == 'resolve' and event.metadata else None,
            gathered_facts=event.metadata.get('gathered_facts') if session.agent == 'resolve' and event.metadata else None,
            reviewer_feedback=event.metadata.get('reviewer_feedback') if session.agent == 'resolve' and event.metadata else None,
            previous_resolution=event.metadata.get('previous_resolution') if session.agent == 'resolve' and event.metadata else None,
        )

    @staticmethod
    def prompt(agent):
        if agent == 'triage':
            from app.agents.triage_agent import triage_prompt

            return triage_prompt()
        path = Path(__file__).with_name('prompts') / 'resolve.md'
        return path.read_text()

    @staticmethod
    def response_message(response):
        try:
            document = response.json()
        except ValueError:
            return None
        choices = document.get('choices') if isinstance(document, dict) else None
        if not isinstance(choices, list) or len(choices) != 1:
            return None
        choice = choices[0]
        message = choice.get('message') if isinstance(choice, dict) else None
        if not isinstance(message, dict) or message.get('role') != 'assistant':
            return None
        return message

    def reject_tool_response(self, session, calls, reason):
        session.activity(
            'agent_tool_rejected',
            call_id=session.active_call_id,
            reason=reason,
            requested_tools=[
                call.get('function', {}).get('name', 'unknown')
                for call in calls or []
                if isinstance(call, dict)
            ],
        )

    async def run_tool(self, session, tools, call, final_request):
        if not isinstance(call, dict) or not isinstance(call.get('id'), str):
            session.activity('agent_tool_rejected', call_id=session.active_call_id, reason='Invalid tool call envelope')
            return self.rejected_tool_result(session, 'The tool call envelope is invalid.')
        function = call.get('function')
        if not isinstance(function, dict) or not isinstance(function.get('name'), str):
            session.activity('agent_tool_rejected', call_id=session.active_call_id, reason='Invalid function call')
            return self.rejected_tool_result(session, 'The function call is invalid.')
        name = function['name']
        try:
            arguments = json.loads(function.get('arguments', '{}'))
            if not isinstance(arguments, dict):
                raise ValueError('Tool arguments must be an object')
            if name == 'record_assessment':
                session.finish(**arguments)
                return json.dumps(session.final)
            if name != 'read_evidence' or final_request:
                raise ValueError('The requested tool is not allowed on this provider request')
            schema = TriageEvidenceRead if session.agent == 'triage' else EvidenceRead
            query = schema.model_validate(arguments)
            return await tools.read_evidence(**query.model_dump())
        except Exception as error:
            reason = str(error) if isinstance(error, (ValueError, BudgetExceeded)) else type(error).__name__
            session.activity('agent_tool_rejected', call_id=session.active_call_id, tool=name, reason=reason)
            return self.rejected_tool_result(session, reason[:300])

    @staticmethod
    def rejected_tool_result(session, reason):
        return json.dumps({
            'rejected': reason,
            'remaining_requests': session.request_limit - session.active_request_number,
            'remaining_evidence_reads': session.remaining_reads,
        })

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
        stored = StoredAssessment(
            identity=AssessmentIdentity(
                assessment_id=assessment.assessment_id,
                incident_id=assessment.incident_id,
                investigation_id=assessment.investigation_id,
                call_id=assessment.call_id,
            ),
            agent=agent,
            target=assessment.target or {},
            investigation_status=assessment.investigation_status,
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
        event = PipelineEvent(
            event_id='resolve:' + incident_id,
            pipeline_id=pipeline_id,
            pipeline_type=request.pipeline_type,
            timestamp=datetime.now(timezone.utc),
            status='failed',
            target=target,
            attempt_history=request.attempt_history,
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
