"""Coordinate triage intake, storage, and optional resolution dispatch."""
from app.agents.runtime import AgentRunner
from app.domain.models import PipelineEvent, TriageDecision


async def run_triage(
    event,
    worker,
    runner: AgentRunner,
    *,
    request_id: str | None = None,
    queue_resolution: bool = False,
    resolution_request_id: str | None = None,
) -> TriageDecision:
    """Store one triage result, then queue resolution only when requested."""
    event = PipelineEvent.model_validate(event)
    incident = worker.intake_event(event, enqueue=False)
    incident_id = incident['incident_id']
    request_id = request_id or 'triage:' + event.event_id
    decision = await runner.triage(
        event,
        incident_id,
        request_id=request_id,
        persist=False,
    )
    assessment = runner.stored_assessment_document(decision, 'triage')
    if queue_resolution and decision.investigation_status == 'completed' and decision.investigation_question:
        runner.investigations.save_triage_and_queue_resolution(
            incident_id=incident_id,
            investigation_id=decision.investigation_id,
            assessment_id=decision.assessment_id,
            call_id=decision.call_id,
            assessment=assessment,
            request_id=resolution_request_id or 'resolve:' + request_id,
            question=decision.investigation_question,
        )
    else:
        runner.investigations.save_assessment(
            incident_id=incident_id,
            investigation_id=decision.investigation_id,
            assessment_id=decision.assessment_id,
            call_id=decision.call_id,
            document=assessment,
            status=decision.investigation_status or 'completed',
        )
    worker.record_activity(incident_id, {
        'kind': 'agent_assessment_saved',
        'investigation_id': decision.investigation_id,
        'assessment_id': decision.assessment_id,
        'call_id': decision.call_id,
    })
    return decision
