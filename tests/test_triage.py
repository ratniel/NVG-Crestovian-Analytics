from fastapi.testclient import TestClient

from app.main import app


client = TestClient(app)


def test_health():
    response = client.get('/health')
    assert response.status_code == 200
    assert response.json() == {'status': 'ok'}


def test_triage_rejects_incomplete_event():
    response = client.post('/triage', json={'event_id': 'incomplete'})
    assert response.status_code == 422


def test_triage_rejects_unknown_event_status():
    response = client.post('/triage', json={
        'event_id': 'invalid-status',
        'pipeline_id': 'pl_crm_sync',
        'pipeline_type': 'batch_etl',
        'timestamp': '2026-07-22T02:16:00Z',
        'status': 'not_a_status',
    })
    assert response.status_code == 422
