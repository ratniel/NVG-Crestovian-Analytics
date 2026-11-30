import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal
from uuid import uuid4

import httpx
from llama_index.core.tools import FunctionTool
from pydantic import BaseModel, ConfigDict, Field

from app.integrations.history import history_evidence
from app.integrations.service_clients import resolver_url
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
    kind: Literal['catalog', 'logs', 'history', 'attempts', 'source', 'task_state']


class EvidenceBatch(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)
    kinds: list[Literal['catalog', 'logs', 'history', 'attempts', 'source', 'task_state', 'configuration', 'schema']] = Field(min_length=1, max_length=3)
    line_count: Literal[3, 5, 7] = 5


class TriageEvidenceBatch(EvidenceBatch):
    kinds: list[Literal['catalog', 'logs', 'history', 'attempts', 'source', 'task_state']] = Field(min_length=1, max_length=3)


class EvidenceTools:
    def __init__(self, session):
        self.session = session

    async def read_evidence(self, kind: Literal['catalog', 'logs', 'history', 'attempts', 'source', 'task_state', 'configuration', 'schema'], line_count: Literal[3, 5, 7] = 5, task_ids: list[str] | None = None, try_numbers: list[int] | None = None, cursor: int = 0) -> str:
        """Read bounded evidence for this incident. Return its reference with the data."""
        session = self.session
        try:
            session.step('tool')
        except BudgetExceeded:
            return json.dumps({
                'limit_exhausted': True,
                'instruction': 'Do not request more evidence. Use the evidence already collected and call record_assessment now.',
            })
        query = EvidenceRead(kind=kind, line_count=line_count, task_ids=task_ids or [], try_numbers=try_numbers or [], cursor=cursor)
        if session.agent == 'triage' and kind in {'configuration', 'schema'}:
            raise ValueError('Live configuration and schema checks require the resolution agent')
        with observation('evidence.' + kind, 'TOOL', session.incident_id, session.agent, query.model_dump(), session.secrets) as span:
            if kind == 'catalog':
                data = catalog_entry(session.event.pipeline_id)
                document = {'source': 'mock_data/pipeline_catalog.json', 'data': data, 'available': data is not None}
            elif kind == 'history':
                document = await history_evidence(session.event, session.runner.backend)
            elif kind == 'attempts':
                attempts = session.event.attempt_history
                data = None if attempts is None else [attempt.model_dump(mode='json') for attempt in attempts if attempt.observed_at <= session.event.timestamp]
                document = {'source': 'event:same-run-attempt-history', 'data': data, 'available': data is not None}
            elif kind == 'source':
                document = self.local_source()
            elif session.runner.backend is None or session.event.target is None:
                document = {'source': 'airflow', 'available': False, 'reason': 'The live evidence backend or target is unavailable', 'data': None}
            else:
                options = {}
                if kind == 'logs':
                    options = query.model_dump(exclude={'kind'})
                    options['character_limit'] = 4000
                document = await session.runner.backend.inspect(kind, session.event.target, as_of=session.event.timestamp, options=options)
                if kind == 'logs':
                    document = self.bound_logs(document, query)
            reference = 'evidence:' + kind + ':' + uuid4().hex
            document.setdefault('observed_at', datetime.now(timezone.utc).isoformat())
            result = self.bounded_document(session.clean({**document, 'reference': reference}))
            session.evidence[reference] = result
            session.activity('agent_evidence', evidence=result)
            record_output(span, result, session.secrets)
            return json.dumps(result)

    async def read_evidence_batch(self, kinds: list[str], line_count: Literal[3, 5, 7] = 5) -> str:
        """Read one to three related evidence kinds. Each read uses the persistent tool budget."""
        query = EvidenceBatch(kinds=kinds, line_count=line_count)
        results = []
        for kind in query.kinds:
            try:
                result = await self.read_evidence(kind, line_count=line_count)
                results.append(json.loads(result))
            except BudgetExceeded:
                return json.dumps({'results': results, 'limit_exhausted': True})
        return json.dumps({'results': results, 'limit_exhausted': False})

    def bounded_document(self, document):
        if not isinstance(document.get('source'), str) or type(document.get('available')) is not bool:
            raise ValueError('The evidence response has no valid source or availability')
        observed_at = datetime.fromisoformat(document['observed_at'].replace('Z', '+00:00'))
        if observed_at.tzinfo is None:
            raise ValueError('The evidence observation time requires a timezone')
        encoded = json.dumps(document)
        if len(encoded) > 6000:
            document = {'reference': document['reference'], 'source': document['source'][:500], 'observed_at': document['observed_at'], 'data': {'excerpt': encoded[:3500]}, 'available': False, 'truncated': True, 'reason': 'The evidence response exceeded the context limit'}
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
            lines = log['lines']
            text = '\n'.join(lines)
            bounded = '\n'.join(lines[:query.line_count])[:remaining]
            if bounded != text:
                document['truncated'] = True
                document['available'] = False
                document['reason'] = 'The backend log response exceeded its bounded contract'
                document['next_cursor'] = None
                log['next_cursor'] = None
            log['lines'] = bounded.splitlines()
            remaining -= len(bounded)
        return document

    def record_assessment(self, action: Literal['retry', 'skip', 'escalate'], reasoning: str, confidence: Literal['high', 'medium', 'low'], evidence_refs: list[str], missing_evidence: list[str], cause: str | None = None):
        """Return the final typed assessment after actual evidence reads. No action executes."""
        return self.session.finish(action=action, reasoning=reasoning, confidence=confidence, evidence_refs=evidence_refs, missing_evidence=missing_evidence, cause=cause)

    async def ask_resolution_question(self, kind: Literal['configuration', 'schema'], question: str) -> str:
        """Ask the private resolver one specific configuration or schema question. No operation executes."""
        session = self.session
        session.step('tool')
        if kind not in {'configuration', 'schema'} or not isinstance(question, str) or not 10 <= len(question.strip()) <= 1000:
            raise ValueError('A specific configuration or schema question is required')
        target = session.event.target
        if target is None:
            raise ValueError('An exact target is required for a resolution question')
        base_url = resolver_url(session.settings.resolver_url)
        payload = session.clean({'dag_id': target.dag_id, 'task_id': target.task_id, 'target': target.model_dump(), 'pipeline_id': session.event.pipeline_id, 'pipeline_type': session.event.pipeline_type, 'incident_id': session.incident_id, 'question': question, 'attempt_history': None if session.event.attempt_history is None else [attempt.model_dump(mode='json') for attempt in session.event.attempt_history]})
        with observation('resolution.question', 'TOOL', session.incident_id, session.agent, {'kind': kind, 'request': payload}, session.secrets) as span:
            async with httpx.AsyncClient(transport=session.runner.resolver_transport, timeout=125, follow_redirects=False) as client:
                response = await client.post(base_url.rstrip('/') + '/resolve', json=payload)
                response.raise_for_status()
                document = response.json()
            if not isinstance(document, dict) or len(json.dumps(document)) > 8000:
                raise ValueError('The resolution service returned an invalid or excessive response')
            reference = 'evidence:resolution-question:' + uuid4().hex
            result = session.clean({'reference': reference, 'source': 'private-resolution-service', 'observed_at': datetime.now(timezone.utc).isoformat(), 'available': True, 'data': document})
            session.evidence[reference] = result
            session.activity('agent_evidence', evidence=result)
            record_output(span, result, session.secrets)
            return json.dumps(result)

    def build(self, background=False):
        schema = TriageEvidenceRead if self.session.agent == 'triage' else EvidenceRead
        batch_schema = TriageEvidenceBatch if self.session.agent == 'triage' else EvidenceBatch
        tools = [FunctionTool.from_defaults(async_fn=self.read_evidence, fn_schema=schema), FunctionTool.from_defaults(async_fn=self.read_evidence_batch, fn_schema=batch_schema), FunctionTool.from_defaults(fn=self.record_assessment, return_direct=True)]
        if background and self.session.agent == 'triage':
            tools.append(FunctionTool.from_defaults(async_fn=self.ask_resolution_question))
        return tools
