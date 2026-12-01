"""HTTP and worker checks with PostgreSQL and external boundary substitutes."""
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from tests.test_worker import event, worker


def offline_model_settings(ModelSettings):
    return ModelSettings(
        api_key='sample-key',
        input_price=Decimal('1'),
        output_price=Decimal('1'),
        price_source='test fixture',
    )


@pytest.mark.parametrize('event_status', ['failed', 'degraded'])
def test_public_triage_persists_assessment_without_background_job(worker, event_status, span_exporter):
    import json
    import httpx
    from app.agent_runtime import AgentRunner, ModelSettings
    from tests.test_agents import completion
    failure = event(status=event_status, pipeline_id='unknown', target=None)
    requests = []
    def provider(request):
        body = json.loads(request.content)
        requests.append(body)
        if len(requests) == 1:
            return completion(body, [('read_evidence', {'kind': 'catalog'})])
        evidence = json.loads(body['messages'][-1]['content'])
        return completion(body, [('record_assessment', {'action': 'retry', 'reasoning': 'The catalog entry is missing.', 'confidence': 'low', 'evidence_refs': [evidence['reference']], 'missing_evidence': [evidence['reference']]})])
    runner = AgentRunner(worker, transport=httpx.MockTransport(provider), settings=offline_model_settings(ModelSettings))
    with TestClient(create_app(worker=worker, runner=runner)) as client:
        response = client.post('/triage', json=failure.model_dump(mode='json'))
        assert response.status_code == 200, response.text
        decision = response.json()
        assert decision['action'] == 'escalate'
        incident = client.get('/incidents/' + decision['incident_id']).json()
        assert incident['events'][0]['status'] == event_status
        assert incident['triage'] == decision
        assert worker.claim_job('worker') is None
        assert len(requests) == 2
        assert len(incident['model_calls']) == 2
        assert client.get('/').status_code == 200
        assert client.get('/static/dashboard.js').status_code == 200
        assert client.get('/health').json() == {'status': 'ok'}
        assert client.get('/ready').status_code == 200
        assert client.get('/budget').json()['limit'] == 3.0
        assert client.get('/incidents').status_code == 200
        summaries = client.get('/incidents').json()
        assert summaries[0]['incident_id'] == decision['incident_id']
        assert 'selected_plan' in summaries[0]
        assert summaries[0]['agent_usage']['triage']['model_requests'] == 2
        assert summaries[0]['agent_usage']['triage']['tool_calls'] == 1
        assert summaries[0]['agent_usage']['triage']['model_request_limit'] == 3
        assert summaries[0]['agent_usage']['triage']['tool_call_limit'] == 2
        assert 'events' not in summaries[0]
        assert 'activity' not in summaries[0]
        assert 'model_calls' not in summaries[0]

    spans = span_exporter.get_finished_spans()
    assert {span.instrumentation_scope.name for span in spans} == {'pipeline-agents'}
    assert {span.name for span in spans} == {'triage.investigation', 'evidence.catalog', 'model.request'}
    agent_span = next(span for span in spans if span.name == 'triage.investigation')
    assert agent_span.parent is None
    agent_input = json.loads(agent_span.attributes['input.value'])
    assert agent_input['original_observation']['event_id'] == failure.event_id
    for span in spans:
        assert span.attributes['session.id'] == decision['incident_id']
        assert span.attributes['openinference.span.kind'] in {'AGENT', 'TOOL', 'LLM'}
        assert json.loads(span.attributes['input.value'])
        assert json.loads(span.attributes['output.value'])
        if span is not agent_span:
            assert span.parent.span_id == agent_span.context.span_id


def test_saved_and_rejected_plan_cannot_execute_and_approval_queues_once(worker):
    from tests.test_worker import exhausted, plan_for
    incident = exhausted(worker)
    investigation = worker.claim_job('investigator')
    worker.finish_job(investigation['job_id'], 'investigator', investigation['delivery_attempts'])
    first = plan_for(worker, incident['incident_id'])
    worker.create_plan(first)
    with TestClient(create_app(worker=worker)) as client:
        assert client.post('/plans/plan_1/save', json={'version': 1}).json()['status'] == 'saved'
        assert worker.claim_job('executor') is None
        rejected = client.post('/plans/plan_1/reject', json={'version': 1})
        assert rejected.status_code == 200
        assert rejected.json()['status'] == 'rejected'
        assert client.post('/plans/plan_1/approve', json={'version': 1, 'reviewer_name': 'Alex'}).status_code == 409
        assert worker.claim_job('executor') is None
        worker.create_plan(plan_for(worker, incident['incident_id'], version=2))
        approval = client.post('/plans/plan_1/approve', json={'version': 2, 'reviewer_name': 'Alex'})
        assert approval.status_code == 200
        repeated = client.post('/plans/plan_1/approve', json={'version': 2, 'reviewer_name': 'Changed'})
        assert repeated.json() == approval.json()
        assert repeated.json()['approval']['reviewer_name'] == 'Alex'
        assert client.post('/plans/plan_1/reject', json={'version': 2}).status_code == 409
        stored = client.get('/plans/plan_1?version=2').json()
        assert stored['plan'] == approval.json()['plan']
        assert stored['approval'] == approval.json()['approval']
        assert stored['assessment_id'] is None
        job = worker.claim_job('executor')
        assert job['document'] == {'plan_id': 'plan_1', 'version': 2}
        assert worker.claim_job('other') is None
        assert client.get('/plans/missing').status_code == 404


def test_public_resolution_forwards_to_private_agent_and_stores_exact_plan(worker, span_exporter):
    import json
    import httpx
    from app.agent_runtime import AgentRunner, ModelSettings
    from app.resolve_service import create_app as create_resolver
    from tests.test_agents import completion
    from tests.test_airflow import target, web_backend
    backend, writes = web_backend()
    def provider(request):
        body = json.loads(request.content)
        results = [json.loads(message['content']) for message in body['messages'] if message['role'] == 'tool']
        if not results:
            return completion(body, [('read_evidence', {'kind': 'configuration'})])
        return completion(body, [('record_assessment', {'action': 'retry', 'reasoning': 'The confirmed setting repair permits this recovery.', 'confidence': 'high', 'evidence_refs': [results[-1]['reference']], 'missing_evidence': []})])
    runner = AgentRunner(worker, backend, transport=httpx.MockTransport(provider), settings=offline_model_settings(ModelSettings))
    with TestClient(create_resolver(worker=worker, adapter=backend, runner=runner)) as private:
        def forward(request):
            assert str(request.url) == 'http://127.0.0.1:8001/resolve'
            payload = json.loads(request.content)
            assert 'airflow_password' not in payload
            response = private.post('/resolve', json=payload)
            return httpx.Response(response.status_code, json=response.json())
        with TestClient(create_app(worker=worker, adapter=backend, resolver_transport=httpx.MockTransport(forward))) as public:
            response = public.post('/resolve', json={'dag_id': 'web_analytics', 'task_id': 'aggregate_metrics', 'target': target().model_dump(), 'airflow_password': 'request-secret'})
            assert response.status_code == 200, response.text
            decision = response.json()
            assert decision['action'] == 'escalate'
            assert decision['status'] == 'pending_approval', decision
            assert decision['proposed_action'] == 'retry'
            saved = public.get('/plans/' + decision['plan_id']).json()
            assert saved['approval'] is None
            assert [operation['kind'] for operation in saved['plan']['operations']] == ['set_variable', 'rerun_task', 'rerun_task']
            incident = public.get('/incidents/' + decision['incident_id']).json()
            assert incident['model_calls'][0]['usage']['total_tokens'] == 120
            assert incident['agent_usage']['resolve']['model_requests'] == 2
            assert incident['agent_usage']['resolve']['tool_calls'] == 1
            assert worker.claim_job('worker') is None
            assert all(write['dry_run'] is True for write in writes)
            mismatch = public.post('/resolve', json={'dag_id': 'web_analytics', 'task_id': 'aggregate_metrics', 'target': target(run_id='other').model_dump(), 'incident_id': decision['incident_id']})
            assert mismatch.status_code == 409

    spans = span_exporter.get_finished_spans()
    assert {span.instrumentation_scope.name for span in spans} == {'pipeline-agents'}
    assert {span.name for span in spans} == {'resolve.investigation', 'evidence.configuration', 'model.request'}
    agent_span = next(span for span in spans if span.name == 'resolve.investigation')
    assert agent_span.parent is None
    for span in spans:
        assert span.attributes['session.id'] == decision['incident_id']
        assert span.attributes['openinference.span.kind'] in {'AGENT', 'TOOL', 'LLM'}
        assert json.loads(span.attributes['input.value'])
        assert json.loads(span.attributes['output.value'])
        if span is not agent_span:
            assert span.parent.span_id == agent_span.context.span_id


def test_callback_worker_uses_http_background_handoff_with_live_history(worker, monkeypatch):
    # Keep local credentials separate from the sample Airflow source name.
    monkeypatch.setenv('POSTGRES_PASSWORD', 'sample-database-secret')
    import json
    from datetime import datetime, timezone
    import httpx
    from app.agent_runtime import AgentRunner, ModelSettings
    from app.airflow_worker import AirflowWorker
    from app.resolve_service import create_app as create_resolver
    from app.worker_main import HTTPInvestigator, HTTPResolver
    from tests.test_agents import completion
    from tests.test_airflow import target, web_backend
    backend, writes = web_backend()
    original = backend.client
    def airflow(request):
        if request.url.path.endswith('/dagRuns'):
            return httpx.Response(200, json={'dag_runs': [{'dag_run_id': 'recent-success', 'state': 'success', 'end_date': '2026-11-30T00:00:00+00:00'}, {'dag_run_id': 'future', 'state': 'success', 'end_date': '2026-12-01T00:00:00+00:00'}], 'total_entries': 2})
        return original.send(request)
    backend.client = httpx.Client(base_url='http://airflow/api/v1/', transport=httpx.MockTransport(airflow))
    def resolve_provider(request):
        body = json.loads(request.content)
        results = [json.loads(message['content']) for message in body['messages'] if message['role'] == 'tool']
        if not results:
            return completion(body, [('read_evidence', {'kind': 'configuration'})])
        return completion(body, [('record_assessment', {'action': 'retry', 'reasoning': 'The setting repair matches the current schema.', 'confidence': 'high', 'evidence_refs': [results[-1]['reference']], 'missing_evidence': []})])
    resolver_runner = AgentRunner(worker, backend, transport=httpx.MockTransport(resolve_provider), settings=offline_model_settings(ModelSettings))
    with TestClient(create_resolver(worker=worker, adapter=backend, runner=resolver_runner), client=('127.0.0.1', 1234)) as resolver:
        def resolve_http(request):
            response = resolver.post(request.url.path, json=json.loads(request.content))
            return httpx.Response(response.status_code, json=response.json())
        seen = []
        def triage_provider(request):
            body = json.loads(request.content)
            seen.append(body)
            assert 'record_assessment' in [tool['function']['name'] for tool in body['tools']]
            results = [json.loads(message['content']) for message in body['messages'] if message['role'] == 'tool']
            if not results:
                return completion(body, [('read_evidence', {'kind': 'history'})])
            history = results[0]
            assert history['source'] == 'airflow:dag_run_history'
            assert [run['run_id'] for run in history['data']] == ['recent-success']
            return completion(body, [('record_assessment', {'action': 'retry', 'reasoning': 'A schema setting repair has a stored plan.', 'confidence': 'high', 'evidence_refs': [result['reference'] for result in results], 'missing_evidence': [], 'investigation_question': 'Does the configured user column match public.web_events?'})])
        runner = AgentRunner(worker, backend, transport=httpx.MockTransport(triage_provider), settings=offline_model_settings(ModelSettings))
        with TestClient(create_app(worker=worker, adapter=backend, runner=runner), client=('127.0.0.1', 1234)) as public:
            failure = event(target=target(), pipeline_id='pl_web_analytics', timestamp=datetime(2026, 11, 30, 1, tzinfo=timezone.utc), error_message='UndefinedColumn: user_uuid')
            captured = public.post('/events', json=failure.model_dump(mode='json'))
            assert captured.status_code == 200
            incident_id = captured.json()['incident_id']
            def investigate_http(request):
                assert str(request.url) == 'http://127.0.0.1:8000/internal/incidents/' + incident_id + '/investigate'
                response = public.post(request.url.path)
                assert response.status_code == 200, response.text
                return httpx.Response(response.status_code, json=response.json())
            investigator = HTTPInvestigator(transport=httpx.MockTransport(investigate_http))
            resolver_client = HTTPResolver(transport=httpx.MockTransport(resolve_http))
            processor = AirflowWorker(worker, backend, investigator=investigator, resolver=resolver_client, lease_seconds=180)
            result = processor.run_once('single-worker')
            assert result['incident_id'] == incident_id
            incident = public.get('/incidents/' + incident_id).json()
            assert incident.get('triage'), {'incident': incident, 'worker_result': result}
            assert incident['triage']['action'] == 'retry', incident['triage']
            assert incident['status'] == 'resolving'
            assert incident['plans'] == []
            resolved = processor.run_once('single-worker')
            assert resolved.incident_id == incident_id
            incident = public.get('/incidents/' + incident_id).json()
            assert incident['status'] == 'pending_approval'
            assert len(incident['plans']) == 1
            assert len(seen) == 2
            assert worker.claim_job('other') is None
            assert all(write['dry_run'] for write in writes)
            investigator.close()
            resolver_client.close()


def test_stopped_resolution_does_not_create_a_diagnostic_plan(worker):
    import httpx
    from app.agent_runtime import AgentRunner, ModelSettings
    from app.resolve_service import create_app as create_resolver
    from tests.test_airflow import target, web_backend
    backend, writes = web_backend()
    transport = httpx.MockTransport(lambda request: httpx.Response(503, json={'error': {'message': 'Unavailable'}}))
    runner = AgentRunner(worker, backend, transport=transport, settings=offline_model_settings(ModelSettings))
    with TestClient(create_resolver(worker=worker, adapter=backend, runner=runner)) as client:
        response = client.post('/resolve', json={'dag_id': 'web_analytics', 'task_id': 'aggregate_metrics', 'target': target().model_dump()})
        assert response.status_code == 200
        decision = response.json()
        assert decision['status'] == 'needs_review'
        assert decision['plan_id'] is None
        incident = worker.get_incident(decision['incident_id'])
        assert incident['plans'] == []
        assert worker.claim_job('executor') is None
        calls = worker.model_calls(decision['incident_id'])
        assert len(calls) == 1
        assert calls[0]['status'] == 'unknown'
        assert all(write['dry_run'] for write in writes)

        with TestClient(create_app(worker=worker, adapter=backend)) as public:
            assert public.get('/incidents/' + decision['incident_id']).json()['plans'] == []
            incident = public.get('/incidents/' + decision['incident_id']).json()
            assert not any(item['kind'] == 'saved' for item in incident['activity'])
            assert decision['plan_id'] is None
            assert worker.claim_job('executor') is None
