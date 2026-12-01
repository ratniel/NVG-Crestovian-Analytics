"""Private resolution service. Plan preparation does not execute a write."""
import asyncio
from dataclasses import replace

from fastapi import HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.agents.context import build_previous_resolution_context
from app.domain.models import RecoveryPlan, ResolveDecision, ResolveRequest, TriageDecision
from app.integrations.catalog import catalog_entry, pipeline_for_dag
from app.service import local_client, request_context, service_app
from app.storage.worker import ConflictError
from app.workflows.events import AirflowWorker
from app.workflows.resolution import (
    ResolutionResult,
    assemble_recovery_plan,
    assessment_id_for_plan,
    independent_resolution_request,
    store_resolution_result,
)


class ResolutionJob(BaseModel):
    model_config = ConfigDict(extra='forbid', str_strip_whitespace=True)

    request_id: str = Field(min_length=1, max_length=128)
    triage_assessment_id: str | None = Field(default=None, min_length=1, max_length=128)
    investigation_question: str | None = Field(default=None, min_length=1, max_length=1000)
    prior_assessment_id: str | None = Field(default=None, min_length=1, max_length=128)
    reviewer_feedback: str | None = Field(default=None, max_length=1200)
    plan_id: str | None = Field(default=None, min_length=1, max_length=128)
    plan_version: int | None = Field(default=None, ge=1)
    investigation_id: str | None = Field(default=None, min_length=1, max_length=128)

    @model_validator(mode='after')
    def identify_job_source(self):
        if self.prior_assessment_id:
            if not all((self.plan_id, self.plan_version, self.investigation_id)):
                raise ValueError('A reviewer request requires its stored plan and investigation')
            if self.triage_assessment_id or self.investigation_question:
                raise ValueError('A reviewer request cannot include triage handoff fields')
        elif not self.triage_assessment_id or not self.investigation_question:
            raise ValueError('A background request requires its triage assessment and question')
        return self


def create_app(*, worker=None, adapter=None, runner=None):
    app = service_app('Private pipeline resolution', worker=worker, adapter=adapter, runner=runner)
    worker = app.state.worker
    adapter = app.state.adapter
    runner = app.state.runner

    @app.post('/resolve', response_model=ResolveDecision)
    async def resolve(request: ResolveRequest):
        return await prepare_resolution(request, request_id=None)

    @app.post('/internal/incidents/{incident_id}/resolve', response_model=ResolveDecision, include_in_schema=False)
    async def resolve_queued(incident_id: str, job: ResolutionJob, request: Request):
        if not local_client(request):
            raise HTTPException(403, 'This route requires a local service connection')
        incident = await asyncio.to_thread(worker.get_incident, incident_id)
        event = AirflowWorker(worker, adapter).incident_event(incident)
        if event.target is None:
            raise ConflictError('An exact incident target is required')
        request_body = ResolveRequest(
            dag_id=event.target.dag_id,
            task_id=event.target.task_id,
            target=event.target,
            pipeline_id=event.pipeline_id,
            pipeline_type=event.pipeline_type,
            incident_id=incident_id,
            question=job.investigation_question,
            attempt_history=event.attempt_history,
        )
        if job.triage_assessment_id:
            stored_triage = await asyncio.to_thread(runner.investigations.assessment, job.triage_assessment_id)
            document = stored_triage['document']
            identity = document.get('identity', {})
            if (
                stored_triage['incident_id'] != incident_id
                or document.get('agent') != 'triage'
                or identity.get('assessment_id') != job.triage_assessment_id
                or identity.get('incident_id') != incident_id
                or identity.get('investigation_id') != stored_triage['investigation_id']
                or document.get('target') != event.target.model_dump(mode='json')
                or document.get('investigation_question') != job.investigation_question
            ):
                raise ConflictError('The triage job does not match its stored assessment')
            request_body = request_body.model_copy(update={'triage': TriageDecision(
                event_id=event.event_id,
                action=document['action'],
                reasoning=document['reasoning'],
                confidence=document['confidence'],
                evidence_refs=document['evidence_refs'],
                missing_evidence=document['missing_evidence'],
                cause=document.get('cause'),
                incident_id=incident_id,
                investigation_id=identity['investigation_id'],
                assessment_id=job.triage_assessment_id,
                call_id=identity.get('call_id'),
                investigation_status=document['investigation_status'],
                target=event.target,
                investigation_question=job.investigation_question,
                stop_reason=document.get('stop_reason'),
            )})
        previous_resolution = None
        if job.prior_assessment_id:
            stored_plan = await asyncio.to_thread(worker.get_plan, job.plan_id, job.plan_version)
            if stored_plan.get('assessment_id') != job.prior_assessment_id:
                raise ConflictError('The reviewer job does not match the stored plan assessment')
            stored = await asyncio.to_thread(runner.investigations.assessment, job.prior_assessment_id)
            identity = stored.get('document', {}).get('identity', {})
            if (
                stored['incident_id'] != incident_id
                or stored['investigation_id'] != job.investigation_id
                or stored['document'].get('agent') != 'resolve'
                or identity.get('assessment_id') != job.prior_assessment_id
                or identity.get('incident_id') != incident_id
                or identity.get('investigation_id') != job.investigation_id
            ):
                raise ConflictError('The prior resolution assessment does not match the incident')
            previous_resolution = build_previous_resolution_context(stored['document'], stored_plan)
        return await prepare_resolution(
            request_body,
            request_id=job.request_id,
            reviewer_feedback=job.reviewer_feedback,
            previous_resolution=previous_resolution,
            source_plan_id=job.plan_id,
            source_plan_version=job.plan_version,
            expected_investigation_id=job.investigation_id,
        )

    async def prepare_resolution(
        selected_request,
        *,
        request_id,
        reviewer_feedback=None,
        previous_resolution=None,
        source_plan_id=None,
        source_plan_version=None,
        expected_investigation_id=None,
    ):
        selected_request = await asyncio.to_thread(request_context, worker, selected_request)
        pipeline_id = pipeline_for_dag(selected_request.dag_id)
        if pipeline_id is None:
            raise ValueError('Unknown pipeline')
        catalog = catalog_entry(pipeline_id)
        if selected_request.pipeline_id and selected_request.pipeline_id != pipeline_id:
            raise ConflictError('The pipeline ID does not match the DAG catalog')
        if 'pipeline_type' in selected_request.model_fields_set and selected_request.pipeline_type != catalog['type']:
            raise ConflictError('The pipeline type does not match the DAG catalog')
        backend = app.state.backends.get(catalog['type'])
        if backend is None:
            raise ValueError('Unknown pipeline type')

        target = selected_request.target
        if selected_request.incident_id is None:
            target = await asyncio.to_thread(backend.resolve_target, selected_request)
            incident = await asyncio.to_thread(worker.open_incident, target)
            selected_request = selected_request.model_copy(update={'incident_id': incident['incident_id']})
            selected_request = await asyncio.to_thread(request_context, worker, selected_request)
        selected_request = selected_request.model_copy(update={
            'target': target or selected_request.target,
            'pipeline_id': pipeline_id,
            'pipeline_type': catalog['type'],
        })
        independent_input = independent_resolution_request(selected_request, runner)
        selected_request = independent_input.request
        if request_id is None:
            request_id = 'resolve:' + selected_request.incident_id

        assessment = await runner.assess_resolution(
            selected_request,
            selected_request.incident_id,
            request_id=request_id,
            reviewer_feedback=reviewer_feedback,
            previous_resolution=previous_resolution,
            gathered_facts=independent_input.gathered_facts,
        )
        if expected_investigation_id and assessment.investigation_id != expected_investigation_id:
            raise ConflictError('The resolution result does not match its queued investigation')

        if source_plan_id:
            plan_id = source_plan_id
            plan_version = source_plan_version + 1
        else:
            plan_id = 'plan-' + assessment.investigation_id
            plan_version = 1

        try:
            stored = await asyncio.to_thread(worker.get_plan, plan_id, plan_version)
        except KeyError:
            stored = None
        if stored is not None:
            plan = stored['plan']
            try:
                linked_id = await asyncio.to_thread(assessment_id_for_plan, worker, plan_id, plan_version)
            except KeyError:
                linked_id = None
            if linked_id not in {None, assessment.assessment_id}:
                raise ConflictError('The stored plan links to another resolution assessment')
            result = ResolutionResult(
                model_assessment=assessment,
                policy_decision=assessment.action,
                policy_reason=None,
                plan=RecoveryPlan.model_validate(plan),
                assessment_id=assessment.assessment_id,
            )
            await asyncio.to_thread(store_resolution_result, worker, result)
            plan = await asyncio.to_thread(worker.get_plan, plan_id, plan_version)
            return await resolution_decision(worker, assessment, plan['plan'])

        result = await asyncio.to_thread(
            assemble_recovery_plan,
            selected_request,
            selected_request.incident_id,
            assessment,
            backend,
            selected_request.attempt_history,
        )
        if result.plan is None:
            await asyncio.to_thread(
                worker.update_incident,
                selected_request.incident_id,
                'needs_review',
                reason=assessment.reasoning,
                resolution=assessment.model_dump(mode='json'),
            )
            return await resolution_decision(worker, assessment, None)

        result = replace(
            result,
            plan=result.plan.model_copy(update={'plan_id': plan_id, 'version': plan_version}),
        )
        await asyncio.to_thread(store_resolution_result, worker, result)
        incident_status = 'pending_approval' if result.plan.executable else 'skipped' if result.plan.action == 'skip' else 'needs_review'
        await asyncio.to_thread(
            worker.update_incident,
            selected_request.incident_id,
            incident_status,
            resolution=assessment.model_dump(mode='json'),
            reason=result.plan.reasoning,
        )
        return await resolution_decision(worker, assessment, result.plan.model_dump(mode='json'))

    return app


async def resolution_decision(worker, assessment, plan):
    calls = await asyncio.to_thread(worker.model_calls, assessment.incident_id, 'resolve')
    totals = [(call.get('usage') or {}).get('total_tokens') for call in calls]
    tokens = sum(totals) if totals and all(type(total) is int for total in totals) else None
    if plan is None:
        status = 'needs_review'
        action = 'escalate'
        proposed_action = assessment.action
        plan_id = None
        plan_version = None
        evidence_refs = assessment.evidence_refs
        missing_evidence = assessment.missing_evidence
        reasoning = assessment.reasoning
    else:
        stored_status = plan.get('status')
        status = stored_status if stored_status in {'pending_approval', 'saved', 'approved', 'executing', 'verifying', 'resolved'} else 'skipped' if plan['action'] == 'skip' else 'needs_review'
        action = 'skip' if plan['action'] == 'skip' else 'escalate'
        proposed_action = plan['proposed_action']
        plan_id = plan['plan_id']
        plan_version = plan['version']
        evidence_refs = plan['evidence_refs']
        missing_evidence = plan['missing_evidence']
        reasoning = plan['reasoning']
    return ResolveDecision(
        dag_id=assessment.target.get('dag_id', ''),
        task_id=assessment.target.get('task_id', ''),
        action=action,
        reasoning=reasoning,
        confidence=assessment.confidence,
        status=status,
        proposed_action=proposed_action,
        incident_id=assessment.incident_id,
        investigation_id=assessment.investigation_id,
        assessment_id=assessment.assessment_id,
        call_id=assessment.call_id,
        investigation_status=assessment.investigation_status,
        target=assessment.target,
        stop_reason=assessment.stop_reason,
        plan_id=plan_id,
        plan_version=plan_version,
        evidence_refs=evidence_refs,
        missing_evidence=missing_evidence,
        llm_calls=len(calls),
        tokens_used=tokens,
    )


app = create_app()
