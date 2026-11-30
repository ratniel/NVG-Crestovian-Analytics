"""Shared service state and local HTTP boundaries."""
import ipaddress
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from app.agents.runtime import AgentRunner
from app.integrations.airflow import AirflowAdapter, AirflowEvidenceError
from app.integrations.service_clients import resolver_url
from app.workflows.events import AirflowWorker
from app.config import Settings
from app.domain.models import ActionTarget, TriageDecision
from app.observability.tracing import configure_tracing
from app.observability.redaction import redact
from app.storage.database import Store
from app.storage.worker import ConflictError, Worker


def request_context(worker, request):
    if request.target and (request.dag_id, request.task_id) != (request.target.dag_id, request.target.task_id):
        raise ConflictError('The request target does not match the DAG and task')
    if request.incident_id is None:
        return request
    incident = worker.get_incident(request.incident_id)
    if not incident.get('target'):
        raise ConflictError('An exact incident target is required')
    target = ActionTarget.model_validate(incident['target'])
    if (request.dag_id, request.task_id) != (target.dag_id, target.task_id):
        raise ConflictError('The request does not identify the incident task')
    if request.target and request.target != target:
        raise ConflictError('The request target does not match the stored incident')
    triage = TriageDecision.model_validate(incident['triage']) if incident.get('triage') else None
    history = request.attempt_history
    if incident['events']:
        history = AirflowWorker(worker, None).incident_event(incident).attempt_history
    return request.model_copy(update={'target': target, 'triage': triage, 'attempt_history': history})


def local_client(request):
    try:
        address = ipaddress.ip_address(request.client.host)
    except (ValueError, AttributeError):
        return False
    return address.is_loopback or address.is_private


def service_app(title, *, worker=None, adapter=None, runner=None):
    settings = Settings.from_env()
    owned_adapter = adapter is None
    adapter = adapter or AirflowAdapter()
    worker = worker or Worker(Store(settings.database_url, settings.database_schema), settings.daily_budget)
    runner = runner or AgentRunner(worker, adapter)

    @asynccontextmanager
    async def lifespan(app):
        configure_tracing()
        worker.store.initialize()
        yield
        if owned_adapter:
            adapter.client.close()

    app = FastAPI(title=title, lifespan=lifespan, telemetry={'tracing': False})
    app.state.worker = worker
    app.state.adapter = adapter
    app.state.runner = runner
    app.state.backends = {'batch_etl': adapter, 'api_ingest': adapter, 'report_export': adapter}

    @app.exception_handler(KeyError)
    async def missing(request, error):
        return JSONResponse({'detail': 'The record was not found'}, status_code=404)

    @app.exception_handler(ConflictError)
    @app.exception_handler(AirflowEvidenceError)
    async def conflict(request, error):
        return JSONResponse({'detail': redact(str(error))}, status_code=409)

    @app.exception_handler(ValueError)
    async def invalid(request, error):
        return JSONResponse({'detail': redact(str(error))}, status_code=422)

    @app.get('/health')
    def health():
        return {'status': 'ok'}

    @app.get('/ready')
    def ready():
        try:
            with worker.store.transaction() as connection:
                connection.execute('SELECT 1 FROM incidents LIMIT 1')
        except Exception:
            return JSONResponse({'status': 'unavailable'}, status_code=503)
        return {'status': 'ready'}

    return app


def incident_view(worker, incident, *, include_approvals=False):
    incident_id = incident['incident_id']
    result = {**incident, 'model_calls': worker.model_calls(incident_id), 'agent_usage': {name: worker.agent_usage(incident_id, name) for name in ('triage', 'resolve')}, 'phoenix_url': 'http://localhost:6006/'}
    if include_approvals:
        plans = []
        for plan in result['plans']:
            stored = worker.get_plan(plan['plan_id'], plan['version'])
            plans.append({**plan, 'approval': stored['approval'], 'assessment_id': stored.get('assessment_id')})
        result['plans'] = plans
    return result
