import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal
from uuid import uuid4

import httpx
from pydantic import BaseModel, ConfigDict, Field

from app.integrations.history import history_evidence
from app.agents.context import EvidenceItem
from app.observability.tracing import observation, record_output
from app.integrations.catalog import catalog_entry
from app.storage.worker import BudgetExceeded


class EvidenceRead(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    kind: Literal['catalog', 'logs', 'history', 'attempts', 'source', 'task_state', 'configuration', 'schema']
    line_count: Literal[3, 5, 7] = 5
    task_ids: list[str] = Field(default_factory=list, max_length=3)
    try_numbers: list[int] = Field(default_factory=list, max_length=3)
    cursor: int = Field(default=0, ge=0, le=1000000)


class TriageEvidenceRead(EvidenceRead):
    kind: Literal['catalog', 'logs', 'history', 'attempts', 'task_state']


class EvidenceTools:
    def __init__(self, session):
        self.session = session

    async def read_evidence(self, kind: Literal['catalog', 'logs', 'history', 'attempts', 'source', 'task_state', 'configuration', 'schema'], line_count: Literal[3, 5, 7] = 5, task_ids: list[str] | None = None, try_numbers: list[int] | None = None, cursor: int = 0) -> str:
        """Read bounded evidence for this incident. Return its reference with the data."""
        session = self.session
        query = EvidenceRead(kind=kind, line_count=line_count, task_ids=task_ids or [], try_numbers=try_numbers or [], cursor=cursor)
        if session.agent == 'triage' and kind not in {'catalog', 'logs', 'history', 'attempts', 'task_state'}:
            return self.unavailable(kind, 'unsupported_read', 'This evidence source is not available to triage')
        session.reserve_read()
        with observation('evidence.' + kind, 'TOOL', session.incident_id, session.agent, query.model_dump(), session.secrets, investigation_id=session.identity.investigation_id, call_id=session.active_call_id) as span:
            try:
                document = await self.read_once(kind, query)
            except Exception as error:
                if not self.temporary(error):
                    document = self.failure(kind, error)
                else:
                    try:
                        session.reserve_read()
                        document = await self.read_once(kind, query)
                    except Exception as retry_error:
                        document = self.failure(kind, retry_error)
            reference = 'evidence:' + kind + ':' + uuid4().hex
            document.setdefault('observed_at', datetime.now(timezone.utc).isoformat())
            document.setdefault('authority', 'verified')
            document.setdefault('error', None if document.get('available') else document.get('reason', 'Evidence is unavailable'))
            result = self.bounded_document(session.clean({**document, 'reference': reference}))
            result.setdefault('authority', 'verified')
            if not result.get('available'):
                result.setdefault('error', result.get('reason', 'Evidence is unavailable'))
            result = {key: result[key] for key in ('reference', 'source', 'observed_at', 'available', 'authority', 'data', 'truncated', 'error') if key in result}
            session.evidence[reference] = result
            session.investigations.register_evidence(session.identity.investigation_id, EvidenceItem.model_validate(result))
            session.activity('agent_evidence', evidence=result)
            record_output(span, result, session.secrets)
            return json.dumps({
                **result,
                'remaining_requests': session.request_limit - session.active_request_number,
                'remaining_evidence_reads': session.remaining_reads,
            })

    async def read_once(self, kind, query):
        session = self.session
        if kind == 'catalog':
            data = catalog_entry(session.event.pipeline_id)
            return {'source': 'mock_data/pipeline_catalog.json', 'data': data, 'available': data is not None, 'reason': None if data is not None else 'Catalog entry is missing'}
        if kind == 'history':
            return await history_evidence(session.event, session.runner.backend)
        if kind == 'attempts':
            attempts = session.event.attempt_history
            data = None if attempts is None else [attempt.model_dump(mode='json') for attempt in attempts if attempt.observed_at <= session.event.timestamp]
            return {'source': 'event:same-run-attempt-history', 'data': data, 'available': data is not None, 'reason': None if data is not None else 'Attempt history is unavailable'}
        if kind == 'source':
            return self.local_source()
        if session.runner.backend is None or session.event.target is None:
            return {'source': 'airflow', 'available': False, 'reason': 'The live evidence backend or exact target is unavailable', 'data': None}
        options = query.model_dump(exclude={'kind'}) if kind == 'logs' else {}
        if kind == 'logs':
            options['character_limit'] = 4000
        document = await session.runner.backend.inspect(kind, session.event.target, as_of=session.event.timestamp, options=options)
        return self.bound_logs(document, query) if kind == 'logs' else document

    def unavailable(self, kind, error_type, message):
        return json.dumps({'source': kind, 'available': False, 'error_type': error_type, 'error': message})

    def failure(self, kind, error):
        return {'source': kind, 'observed_at': datetime.now(timezone.utc).isoformat(), 'available': False, 'data': None, 'error': type(error).__name__ + ': evidence read failed'}

    @staticmethod
    def temporary(error):
        return isinstance(error, (httpx.TimeoutException, httpx.TransportError))

    def bounded_document(self, document):
        if not isinstance(document.get('source'), str) or type(document.get('available')) is not bool:
            raise ValueError('The evidence response has no valid source or availability')
        observed_at = document.get('observed_at') or datetime.now(timezone.utc).isoformat()
        observed_at = datetime.fromisoformat(observed_at.replace('Z', '+00:00'))
        if observed_at.tzinfo is None:
            raise ValueError('The evidence observation time requires a timezone')
        document['observed_at'] = observed_at.isoformat()
        if not document['available'] and not document.get('error'):
            document['error'] = document.get('reason', 'Evidence is unavailable')
        encoded = json.dumps(document)
        if len(encoded) > 6000:
            document = {'reference': document['reference'], 'source': document['source'][:500], 'observed_at': document['observed_at'], 'data': {'excerpt': encoded[:3500]}, 'available': False, 'authority': document.get('authority', 'verified'), 'truncated': True, 'reason': 'The evidence response exceeded the context limit', 'error': 'The evidence response exceeded the context limit'}
        return document

    def local_source(self):
        entry = catalog_entry(self.session.event.pipeline_id)
        root = Path(__file__).resolve().parents[2] / 'airflow' / 'dags'
        path = root / (entry['dag_id'] + '.py')
        if not path.resolve().is_relative_to(root.resolve()) or not path.is_file():
            return {'source': 'local-dag-source', 'available': False, 'data': None, 'reason': 'The catalog DAG source is unavailable'}
        with path.open() as source:
            text = source.read(4001)
        return {'source': 'local:' + str(path), 'data': text[:4000], 'available': True, 'truncated': len(text) > 4000, 'deployed_verified': False}

    def bound_logs(self, document, query):
        if not isinstance(document, dict) or not isinstance(document.get('data'), dict):
            raise ValueError('The log backend returned an invalid response')
        document = self.session.clean(document)
        logs = document['data'].get('segments')
        if not isinstance(logs, list) or len(logs) > 9:
            raise ValueError('The log backend returned an invalid log set')
        remaining = 4000
        for log in logs:
            if not isinstance(log, dict) or not isinstance(log.get('lines'), list) or not all(isinstance(line, str) for line in log['lines']):
                raise ValueError('The log backend returned invalid log text')
            if type(log.get('cursor')) is not int or log['cursor'] < 0:
                raise ValueError('The log backend returned an invalid cursor')
            original_next = log.get('next_cursor')
            if original_next is not None and (type(original_next) is not int or original_next <= log['cursor']):
                raise ValueError('The log backend returned an invalid next cursor')
            lines = log['lines'][:query.line_count]
            bounded = []
            for line in lines:
                if remaining <= 0:
                    break
                clipped = line[:remaining]
                bounded.append(clipped)
                remaining -= len(clipped) + 1
                if clipped != line:
                    document['truncated'] = True
                    document['available'] = False
                    document['reason'] = 'The backend log response exceeded its bounded contract'
                    break
            if len(bounded) != len(log['lines']) or any(source != output for source, output in zip(log['lines'], bounded)):
                document['truncated'] = True
                document['available'] = False
                document['reason'] = 'The backend log response exceeded its bounded contract'
                if original_next is not None:
                    log['next_cursor'] = log['cursor'] + len(bounded)
            log['lines'] = bounded
        return document

    def record_assessment(self, action: Literal['retry', 'skip', 'escalate'], reasoning: str, confidence: Literal['high', 'medium', 'low'], evidence_refs: list[str], missing_evidence: list[str], cause: str | None = None, investigation_question: str | None = None):
        """Return the final typed assessment after actual evidence reads. No action executes."""
        return self.session.finish(action=action, reasoning=reasoning, confidence=confidence, evidence_refs=evidence_refs, missing_evidence=missing_evidence, cause=cause, investigation_question=investigation_question)

    def definitions(self, *, final_only=False):
        if final_only:
            names = {'record_assessment'}
        else:
            names = {'read_evidence', 'record_assessment'}
        definitions = []
        if 'read_evidence' in names:
            kinds = ['catalog', 'logs', 'history', 'attempts', 'task_state'] if self.session.agent == 'triage' else ['catalog', 'logs', 'history', 'attempts', 'source', 'task_state', 'configuration', 'schema']
            definitions.append({
                'type': 'function',
                'function': {
                    'name': 'read_evidence',
                    'description': 'Read one bounded evidence source for this investigation.',
                    'parameters': {
                        'type': 'object',
                        'properties': {
                            'kind': {'type': 'string', 'enum': kinds},
                            'line_count': {'type': 'integer', 'enum': [3, 5, 7], 'default': 5},
                            'task_ids': {'type': 'array', 'items': {'type': 'string'}, 'maxItems': 3},
                            'try_numbers': {'type': 'array', 'items': {'type': 'integer'}, 'maxItems': 3},
                            'cursor': {'type': 'integer', 'minimum': 0, 'maximum': 1000000, 'default': 0},
                        },
                        'required': ['kind'],
                        'additionalProperties': False,
                    },
                },
            })
        definitions.append({
            'type': 'function',
            'function': {
                'name': 'record_assessment',
                'description': 'Record the final assessment. This tool does not execute an operation.',
                'parameters': {
                    'type': 'object',
                    'properties': {
                        'action': {'type': 'string', 'enum': ['retry', 'skip', 'escalate']},
                        'reasoning': {'type': 'string', 'maxLength': 4000},
                        'confidence': {'type': 'string', 'enum': ['high', 'medium', 'low']},
                        'evidence_refs': {'type': 'array', 'items': {'type': 'string'}, 'minItems': 1, 'maxItems': 32},
                        'missing_evidence': {'type': 'array', 'items': {'type': 'string'}, 'maxItems': 32},
                        'cause': {'type': ['string', 'null'], 'maxLength': 1000},
                        'investigation_question': {'type': ['string', 'null'], 'maxLength': 1000},
                    },
                    'required': ['action', 'reasoning', 'confidence', 'evidence_refs', 'missing_evidence'],
                    'additionalProperties': False,
                },
            },
        })
        return definitions
