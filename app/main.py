"""Public assessment routes and recovery dashboard."""
import asyncio
from pathlib import Path

import httpx

from fastapi import HTTPException, Query, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field

from app.api.plan_review import router as plan_review_router
from app.workflows.events import AirflowWorker
from app.config import Settings
from app.domain.models import PipelineEvent, ResolveDecision, ResolveRequest, TriageDecision
from app.service import incident_view, local_client, request_context, resolver_url, service_app
from app.workflows.triage import run_triage


class PlanVersion(BaseModel):
    model_config = ConfigDict(extra='forbid')
    version: int = Field(ge=1)


class PlanApproval(PlanVersion):
    reviewer_name: str = Field(min_length=1, max_length=120)


def create_app(*, worker=None, adapter=None, runner=None, resolver_transport=None):
    app = service_app('Pipeline recovery console', worker=worker, adapter=adapter, runner=runner)
    worker = app.state.worker
    runner = app.state.runner
    static = Path(__file__).parent / 'static'
    app.mount('/static', StaticFiles(directory=static), name='static')
    app.include_router(plan_review_router)

    @app.get('/', include_in_schema=False)
    def dashboard():
        return FileResponse(static / 'index.html')

    @app.post('/triage', response_model=TriageDecision)
    async def triage(event: PipelineEvent):
        decision = await run_triage(event, worker, runner)
        status = 'needs_review' if decision.action == 'escalate' else 'assessed'
        await asyncio.to_thread(worker.update_incident, decision.incident_id, status, triage=decision.model_dump(mode='json'))
        return decision

    @app.post('/resolve', response_model=ResolveDecision)
    async def resolve(request: ResolveRequest):
        request = await asyncio.to_thread(request_context, worker, request)
        try:
            async with httpx.AsyncClient(transport=resolver_transport, timeout=135, follow_redirects=False) as client:
                response = await client.post(resolver_url() + '/resolve', json=request.model_dump(mode='json', exclude_unset=True))
        except httpx.HTTPError:
            raise HTTPException(503, 'The private resolution service is unavailable') from None
        if response.status_code in {404, 409, 422}:
            raise HTTPException(response.status_code, 'The private resolution service could not prepare this request')
        if response.status_code != 200 or len(response.content) > 16000:
            raise HTTPException(502, 'The private resolution service returned an invalid response')
        try:
            return ResolveDecision.model_validate(response.json())
        except ValueError:
            raise HTTPException(502, 'The private resolution service returned an invalid decision') from None

    @app.post('/events')
    def capture(event: PipelineEvent):
        return AirflowWorker(worker, app.state.adapter).capture(event)

    @app.post('/internal/incidents/{incident_id}/investigate', response_model=TriageDecision, include_in_schema=False)
    async def investigate(incident_id: str, request: Request):
        if not local_client(request):
            raise HTTPException(403, 'This route requires a local service connection')
        incident = await asyncio.to_thread(worker.get_incident, incident_id)
        event = AirflowWorker(worker, app.state.adapter).incident_event(incident)
        decision = await run_triage(event, worker, runner, queue_resolution=True)
        current = await asyncio.to_thread(worker.get_incident, incident_id)
        status = 'assessed'
        if decision.action == 'escalate':
            status = 'needs_review'
        if decision.investigation_question and decision.investigation_status == 'completed':
            status = 'resolving'
        if current['plans']:
            status = current['plans'][-1]['status']
        await asyncio.to_thread(worker.update_incident, incident_id, status, triage=decision.model_dump(mode='json'))
        return decision

    @app.get('/incidents')
    def incidents(limit: int = Query(default=100, ge=1, le=500)):
        return [incident_view(worker, incident) for incident in worker.list_incidents(limit)]

    @app.get('/incident-summaries')
    def incident_summaries(limit: int = Query(default=100, ge=1, le=500)):
        return [
            {**summary, 'phoenix_url': 'http://localhost:6006/'}
            for summary in worker.list_incident_summaries(limit)
        ]

    @app.get('/incidents/{incident_id}')
    def incident(incident_id: str):
        return incident_view(worker, worker.get_incident(incident_id), include_approvals=True)

    @app.get('/budget')
    def budget():
        return worker.model_budget()

    @app.get('/dashboard-config', include_in_schema=False)
    def dashboard_config():
        settings = Settings.from_env()
        return {'poll_interval_ms': settings.dashboard_poll_interval_ms, 'daily_budget_usd': float(worker.model_budget()['limit'])}

    @app.get('/plans/{plan_id}')
    def plan(plan_id: str, version: int | None = Query(default=None, ge=1)):
        return worker.get_plan(plan_id, version)

    @app.post('/plans/{plan_id}/save')
    def save(plan_id: str, command: PlanVersion):
        return worker.save_plan(plan_id, command.version)

    @app.post('/plans/{plan_id}/reject')
    def reject(plan_id: str, command: PlanVersion):
        return worker.reject_plan(plan_id, command.version)

    @app.post('/plans/{plan_id}/approve')
    def approve(plan_id: str, command: PlanApproval):
        return worker.approve_plan(plan_id, command.version, command.reviewer_name)

    return app


app = create_app()
