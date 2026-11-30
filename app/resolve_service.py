"""Private resolution agent service. Plan preparation never executes a write."""
import asyncio

from app.domain.models import ResolveDecision, ResolveRequest
from app.service import request_context, service_app
from app.integrations.catalog import catalog_entry, pipeline_for_dag
from app.storage.worker import ConflictError


def create_app(*, worker=None, adapter=None, runner=None):
    app = service_app('Private pipeline resolution', worker=worker, adapter=adapter, runner=runner)
    worker = app.state.worker
    adapter = app.state.adapter
    runner = app.state.runner

    @app.post('/resolve', response_model=ResolveDecision)
    async def resolve(request: ResolveRequest):
        request = await asyncio.to_thread(request_context, worker, request)
        pipeline_id = pipeline_for_dag(request.dag_id)
        if pipeline_id is None:
            raise ValueError('Unknown pipeline')
        catalog = catalog_entry(pipeline_id)
        if request.pipeline_id and request.pipeline_id != pipeline_id:
            raise ConflictError('The pipeline ID does not match the DAG catalog')
        if 'pipeline_type' in request.model_fields_set and request.pipeline_type != catalog['type']:
            raise ConflictError('The pipeline type does not match the DAG catalog')
        backend = app.state.backends.get(catalog['type'])
        if backend is None:
            raise ValueError('Unknown pipeline type')
        target = await asyncio.to_thread(backend.resolve_target, request)
        if request.incident_id is None:
            incident = await asyncio.to_thread(worker.open_incident, target)
            request = request.model_copy(update={'incident_id': incident['incident_id']})
            request = await asyncio.to_thread(request_context, worker, request)
        request = request.model_copy(update={'target': target, 'pipeline_id': pipeline_id, 'pipeline_type': catalog['type']})
        plan = await runner.resolve(request, request.incident_id)
        status = 'pending_approval' if plan.executable else 'needs_review'
        plan = plan.model_copy(update={'action': 'escalate', 'status': status})
        await asyncio.to_thread(worker.create_plan, plan)
        await asyncio.to_thread(worker.update_incident, plan.incident_id, status, reason=plan.reasoning)
        calls = await asyncio.to_thread(worker.model_calls, plan.incident_id, 'resolve')
        totals = [(call.get('usage') or {}).get('total_tokens') for call in calls]
        tokens = sum(totals) if totals and all(type(total) is int for total in totals) else None
        return ResolveDecision(dag_id=target.dag_id, task_id=target.task_id, action='escalate', reasoning=plan.reasoning, status=status, proposed_action=plan.proposed_action, incident_id=plan.incident_id, target=target, plan_id=plan.plan_id, plan_version=plan.version, evidence_refs=plan.evidence_refs, missing_evidence=plan.missing_evidence, llm_calls=len(calls), tokens_used=tokens)

    return app


app = create_app()
