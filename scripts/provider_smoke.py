"""Check a native evidence read and typed assessment with a persistent call ledger."""

import argparse
import asyncio
import importlib.metadata
import json
import os
from datetime import datetime, timezone
from decimal import Decimal

import httpx
from dotenv import dotenv_values

from app.agents.runtime import AgentRunner, ModelSettings
from app.domain.models import PipelineEvent
from app.observability.tracing import sanitized
from app.storage.database import Store
from app.worker import Worker


def offline_provider(request):
    body = json.loads(request.content)
    results = [message for message in body['messages'] if message['role'] == 'tool']
    if not results:
        name = 'read_evidence'
        arguments = {'kind': 'catalog'}
    else:
        evidence = json.loads(results[-1]['content'])
        name = 'record_assessment'
        arguments = {'action': 'escalate', 'reasoning': 'This synthetic check has no live incident.', 'confidence': 'low', 'evidence_refs': [evidence['reference']], 'missing_evidence': ['live incident']}
    message = {'role': 'assistant', 'content': None, 'tool_calls': [{'id': 'offline-' + str(len(results)), 'type': 'function', 'function': {'name': name, 'arguments': json.dumps(arguments)}}]}
    return httpx.Response(200, json={'id': 'offline-check', 'object': 'chat.completion', 'created': 1, 'model': body['model'], 'choices': [{'index': 0, 'message': message, 'finish_reason': 'tool_calls'}], 'usage': {'prompt_tokens': 100, 'completion_tokens': 20, 'total_tokens': 120}})


async def run(args):
    config = dotenv_values(args.env_file) if args.env_file else os.environ
    input_price = config.get('LLM_INPUT_PRICE_PER_MILLION')
    output_price = config.get('LLM_OUTPUT_PRICE_PER_MILLION')
    settings = ModelSettings(
        api_key=config.get('LLM_API_KEY', 'offline-check'),
        base_url=config.get('LLM_BASE_URL') or ModelSettings.base_url,
        model=config.get('LLM_MODEL') or ModelSettings.model,
        model_limit=args.max_requests,
        input_price=Decimal(input_price) if input_price else None,
        output_price=Decimal(output_price) if output_price else None,
        price_source=config.get('LLM_PRICE_SOURCE') or None,
    )
    database_url = config.get('DATABASE_URL') or 'postgresql://airflow:airflow@localhost:5432/airflow'
    store = Store(database_url, schema='provider_smoke')
    store.initialize()
    worker = Worker(store)
    event = PipelineEvent(event_id='provider-smoke:' + args.case_id, pipeline_id='pl_crm_sync', pipeline_type='batch_etl', timestamp=datetime(2026, 11, 30, tzinfo=timezone.utc), status='failed', error_code='SYNTHETIC_PROVIDER_CHECK', error_message='This synthetic event checks the catalog evidence tool and typed assessment. No real incident data is supplied.')
    incident = worker.intake_event(event)
    incident_id = incident['incident_id']
    prior_activity_count = len(incident['activity'])
    transport = httpx.MockTransport(offline_provider) if args.offline else None
    runner = AgentRunner(worker, transport=transport, settings=settings)
    decision = await runner.triage(event, incident_id)
    activity = worker.get_incident(incident_id)['activity'][prior_activity_count:]
    final_seen = any(item.get('kind') == 'agent_assessment' for item in activity)
    evidence_seen = any(item.get('kind') == 'agent_evidence' for item in activity)
    report = {'status': 'passed' if final_seen and evidence_seen else 'unverified', 'offline': args.offline, 'incident_id': incident_id, 'model': settings.model, 'provider': settings.base_url, 'decision': decision.model_dump(mode='json'), 'calls': worker.model_calls(incident_id, 'triage'), 'versions': {name: importlib.metadata.version(name) for name in ('llama-index-core', 'llama-index-llms-openai-like', 'llama-index-llms-openai', 'openai')}}
    print(json.dumps(sanitized(report, (settings.api_key,))))
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--case-id', required=True)
    parser.add_argument('--env-file')
    parser.add_argument('--offline', action='store_true')
    parser.add_argument('--max-requests', type=int, choices=range(1, 5), default=4)
    raise SystemExit(asyncio.run(run(parser.parse_args())))
