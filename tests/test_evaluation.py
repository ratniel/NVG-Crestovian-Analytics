"""Check sample evaluation behavior at the public HTTP boundary."""
import json

import httpx
import pytest
from fastapi.testclient import TestClient

from app.agent_runtime import AgentRunner, ModelSettings
from app.main import create_app
from scripts.evaluate import evaluate_case
from tests.test_worker import worker


@pytest.mark.parametrize(('case_id', 'http_status', 'action'), [
    ('D07', 200, 'escalate'),
    ('D16', 200, 'escalate'),
    ('E05', 422, None),
])
def test_policy_samples_use_provider_and_keep_policy_decisions(worker, case_id, http_status, action):
    from pathlib import Path
    from tests.test_agents import completion
    cases = json.loads((Path(__file__).resolve().parents[1] / 'evals/cases.json').read_text())
    case = next(case for case in cases if case['id'] == case_id)
    requests = []
    def provider(request):
        body = json.loads(request.content)
        requests.append(body)
        if len(requests) == 1:
            return completion(body, [('read_evidence', {'kind': 'catalog'})])
        evidence = json.loads(body['messages'][-1]['content'])
        assessment = {'action': 'retry', 'reasoning': 'The evidence supports a retry.', 'confidence': 'medium', 'evidence_refs': [evidence['reference']], 'missing_evidence': []}
        return completion(body, [('record_assessment', assessment)])
    runner = AgentRunner(worker, transport=httpx.MockTransport(provider), settings=ModelSettings(api_key='unused'))
    with TestClient(create_app(worker=worker, runner=runner)) as client:
        response = client.post('/triage', json=case['input']['event'])
        assert response.status_code == http_status
        assert response.json().get('action') == action
        if action is not None:
            assert len(requests) == 2
            incident = client.get('/incidents/' + response.json()['incident_id']).json()
            assert len(incident['model_calls']) == 2
            assert incident['operations'] == []
        else:
            assert requests == []
        assert worker.claim_job('test-evaluation') is None


def test_offline_evaluator_uses_mock_assessment_and_keeps_policy_result(worker):
    from pathlib import Path
    cases = json.loads((Path(__file__).resolve().parents[1] / 'evals/cases.json').read_text())
    case = next(case for case in cases if case['id'] == 'D07')

    result = evaluate_case(case, worker)

    assert result['status'] == 'passed', json.dumps(result)
    assert result['action'] == 'escalate'
    assert result['investigation_status'] == 'completed'
    assert result['investigation_id']
    assert result['assessment_id']
    assert result['call_id']
    assert result['model_requests'] == 2
    assert result['operations'] == 0
