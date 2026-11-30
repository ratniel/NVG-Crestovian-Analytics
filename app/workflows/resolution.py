"""Keep the resolution assessment separate from its validated recovery plan."""
from dataclasses import dataclass
from typing import Literal

from app.agents.runtime import AgentAssessment
from app.domain.models import PlanOperation, RecoveryPlan, ResolveRequest
from app.domain.policy import get_policy


@dataclass(frozen=True)
class ResolutionResult:
    model_assessment: AgentAssessment
    policy_decision: Literal['retry', 'skip', 'escalate'] | None
    policy_reason: str | None
    plan: RecoveryPlan | None
    assessment_id: str | None = None


def independent_resolution_request(request):
    """Remove the prior triage conclusion before resolution model use."""
    request = ResolveRequest.model_validate(request)
    return request.model_copy(update={'triage': None})


def assemble_recovery_plan(request, incident_id, assessment, adapter, attempt_history=None):
    """Validate model intent against current evidence before approval."""
    request = ResolveRequest.model_validate(request)
    assessment = AgentAssessment.model_validate(assessment)
    if getattr(assessment, 'investigation_status', 'completed') == 'stopped':
        return _result(assessment, None, None, None)

    plan = adapter.prepare_plan(request, incident_id, assessment, attempt_history)
    target_mismatch = (plan.target.dag_id, plan.target.task_id) != (request.dag_id, request.task_id)
    exact_target_mismatch = request.target is not None and plan.target != request.target
    if plan.incident_id != incident_id or target_mismatch or exact_target_mismatch:
        raise ValueError('The recovery plan does not match the selected incident target')

    plan = plan.model_copy(deep=True)
    plan.proposed_action = assessment.action
    plan.reasoning = assessment.reasoning
    plan.evidence_refs = list(dict.fromkeys(plan.evidence_refs + assessment.evidence_refs))
    plan.missing_evidence = list(dict.fromkeys(plan.missing_evidence + assessment.missing_evidence))

    if assessment.action == 'skip':
        plan.action = 'skip'
        plan.status = 'assessed'
        plan.executable = False
        plan.operations = []
        return _result(assessment, 'skip', None, plan)

    if assessment.action == 'escalate':
        plan.action = 'escalate'
        plan.status = 'assessed'
        plan.executable = False
        plan.operations = []
        return _result(assessment, 'escalate', None, plan)

    return _validate_retry_plan(assessment, plan)


def _validate_retry_plan(assessment, plan):
    policy = get_policy(plan.pipeline_type)
    error = policy.plan_error(plan) if policy is not None and plan.executable else None
    if plan.executable and error is None:
        plan.action = 'retry'
        plan.status = 'pending_approval'
        return _result(assessment, 'retry', None, plan)

    reason = error or 'Current repair or upstream recovery is not established.'
    plan.action = 'escalate'
    plan.status = 'needs_review'
    plan.executable = False
    plan.missing_evidence = list(dict.fromkeys(plan.missing_evidence + [reason]))
    plan.operations = [_manual_remediation(plan)]
    return _result(assessment, 'escalate', reason, plan)


def store_resolution_result(worker, result):
    """Store a plan and its exact assessment link in incident activity."""
    if result.plan is None:
        return False
    if not result.assessment_id:
        raise ValueError('The stored resolution assessment ID is required')

    worker.create_plan(result.plan)
    stored = worker.get_plan(result.plan.plan_id, result.plan.version)
    plan = RecoveryPlan.model_validate(stored['plan'])
    if plan.incident_id != result.plan.incident_id:
        raise ValueError('The stored plan belongs to another incident')

    try:
        prior_assessment_id = assessment_id_for_plan(worker, plan.plan_id, plan.version)
    except KeyError:
        prior_assessment_id = None
    if prior_assessment_id:
        if prior_assessment_id != result.assessment_id:
            raise ValueError('The stored plan version links to another assessment')
        return False

    worker.record_activity(
        plan.incident_id,
        {
            'kind': 'resolution_plan_assessment',
            'plan_id': plan.plan_id,
            'version': plan.version,
            'assessment_id': result.assessment_id,
        },
    )
    return True


def assessment_id_for_plan(worker, plan_id, version):
    """Return the stored assessment ID linked to one exact plan version."""
    plan = RecoveryPlan.model_validate(worker.get_plan(plan_id, version)['plan'])
    incident = worker.get_incident(plan.incident_id)
    matches = [
        entry['assessment_id']
        for entry in incident.get('activity', [])
        if (entry.get('kind'), entry.get('plan_id'), entry.get('version'))
        == ('resolution_plan_assessment', plan_id, version)
        and isinstance(entry.get('assessment_id'), str)
    ]
    if not matches:
        raise KeyError((plan_id, version))
    if len(set(matches)) > 1:
        raise ValueError('The stored plan version links to conflicting assessments')
    return matches[0]


def _result(assessment, decision, reason, plan):
    return ResolutionResult(
        model_assessment=assessment,
        policy_decision=decision,
        policy_reason=reason,
        plan=plan,
        assessment_id=getattr(assessment, 'assessment_id', None),
    )


def _manual_remediation(plan):
    description = 'Establish a verified repair or upstream recovery before another attempt.'
    return PlanOperation(
        operation_id='manual_remediation',
        kind='manual',
        target=plan.target,
        description=description,
    )
