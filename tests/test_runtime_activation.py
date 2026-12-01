import json
import os
from datetime import datetime, timezone
from uuid import uuid4

import httpx
import pytest

from app.agent_runtime import AgentRunner, ModelSettings
from app.models import PipelineEvent
from app.store import Store
from app.worker import Worker
from scripts.provider_smoke import offline_provider


@pytest.fixture
def worker():
    store = Store(os.getenv('TEST_DATABASE_URL', 'postgresql://airflow:airflow@localhost:5432/airflow'), 'test_runtime_' + uuid4().hex)
    store.initialize()
    yield Worker(store)
    store.drop_schema()


@pytest.mark.asyncio
async def test_default_transport_runs_bounded_redacted_requests_with_a_persistent_ledger(worker, monkeypatch):
    requests = []

    async def provider(transport, request):
        assert str(request.url) == 'https://openrouter.ai/api/v1/chat/completions'
        body = json.loads(request.content)
        assert body['model'] == 'deepseek/deepseek-v4.1-flash-1017'
        assert body['max_tokens'] == 2048
        assert len(request.content) <= 24000
        assert 'sample-key' not in request.content.decode()
        assert 'private-password' not in request.content.decode()
        requests.append(request)
        assert len(worker.model_calls(incident_id, 'triage')) == len(requests)
        return await httpx.MockTransport(offline_provider).handle_async_request(request)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', provider)
    event = PipelineEvent(event_id='runtime-activation', pipeline_id='pl_crm_sync', pipeline_type='batch_etl', timestamp=datetime.now(timezone.utc), status='failed', error_message='sample-key', metadata={'password': 'private-password'})
    incident_id = worker.intake_event(event)['incident_id']
    runner = AgentRunner(worker, settings=ModelSettings(api_key='sample-key'))
    decision = await runner.triage(event, incident_id)
    assert decision.reasoning == 'This synthetic check has no live incident.'
    assert len(requests) == 2
    assert all(call['status'] == 'settled' for call in worker.model_calls(incident_id, 'triage'))


@pytest.mark.asyncio
@pytest.mark.parametrize('settings, reason', [
    (ModelSettings(api_key='sample-key', base_url='https://example.invalid/v1'), 'pricing is missing'),
    (ModelSettings(api_key='sample-key', model='unpriced-model'), 'pricing is missing'),
])
async def test_unpriced_destination_or_unknown_price_stops_before_transmission(worker, monkeypatch, settings, reason):
    requests = []

    async def provider(transport, request):
        requests.append(request)
        return httpx.Response(500)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', provider)
    event = PipelineEvent(event_id='runtime-denied', pipeline_id='pl_crm_sync', pipeline_type='batch_etl', timestamp=datetime.now(timezone.utc), status='failed')
    incident_id = worker.intake_event(event)['incident_id']
    decision = await AgentRunner(worker, settings=settings).triage(event, incident_id)
    assert reason in decision.stop_reason.lower()
    assert decision.action == 'escalate'
    assert requests == []
    assert worker.model_calls(incident_id, 'triage') == []


def test_settings_read_generic_provider_configuration(monkeypatch):
    monkeypatch.delenv('LLM_BASE_URL', raising=False)
    monkeypatch.delenv('LLM_MODEL', raising=False)
    monkeypatch.setenv('LLM_API_KEY', 'provider-key')
    settings = ModelSettings.from_env()
    assert settings.api_key == 'provider-key'
    assert settings.base_url == 'https://openrouter.ai/api/v1'
    assert settings.model == 'deepseek/deepseek-v4.1-flash-1017'


def test_settings_read_configured_google_endpoint_and_model(monkeypatch):
    monkeypatch.setenv('LLM_BASE_URL', 'https://generativelanguage.googleapis.com/v1beta/openai')
    monkeypatch.setenv('LLM_MODEL', 'gemma-4-31b-it')
    settings = ModelSettings.from_env()
    assert settings.base_url == 'https://generativelanguage.googleapis.com/v1beta/openai'
    assert settings.model == 'gemma-4-31b-it'


@pytest.mark.asyncio
@pytest.mark.parametrize('document', [
    [{'error': {'code': 503, 'status': 'UNAVAILABLE'}}],
    None,
    {'choices': None, 'usage': None},
    {'usage': {'http_status': 200, 'model': 'untrusted-model'}},
    {'choices': [None, {'message': None}, {'message': {'tool_calls': None}}], 'usage': []},
])
async def test_malformed_unavailable_response_keeps_http_status_and_unknown_usage(worker, document):
    requests = []

    def provider(request):
        requests.append(request)
        return httpx.Response(503, content=json.dumps(document), headers={'content-type': 'application/json'})

    event = PipelineEvent(event_id='malformed-provider', pipeline_id='pl_crm_sync', pipeline_type='batch_etl', timestamp=datetime.now(timezone.utc), status='failed')
    incident_id = worker.intake_event(event)['incident_id']
    runner = AgentRunner(worker, settings=ModelSettings(api_key='sample-key'), transport=httpx.MockTransport(provider))
    decision = await runner.triage(event, incident_id)
    assert decision.action == 'escalate'
    assert len(requests) == 1
    calls = worker.model_calls(incident_id, 'triage')
    assert calls[0]['status'] == 'unknown'
    assert calls[0]['actual_cost'] is None
    assert calls[0]['usage']['http_status'] == 503
