"""Keep the resolution assessment separate from its validated recovery plan."""
from dataclasses import dataclass
from typing import Literal

from app.agents.context import EvidenceItem
from app.agents.runtime import AgentAssessment
from app.domain.models import ActionTarget, PlanOperation, RecoveryPlan, ResolveRequest
from app.domain.policy import get_policy


@dataclass(frozen=True)
class ResolutionResult:
    model_assessment: AgentAssessment
    policy_decision: Literal['retry', 'skip', 'escalate'] | None
    policy_reason: str | None
    plan: RecoveryPlan | None
    assessment_id: str | None = None


@dataclass(frozen=True)
class IndependentResolutionInput:
    request: ResolveRequest
    gathered_facts: tuple[EvidenceItem, ...]


def independent_resolution_request(request, runner=None):
    """Keep only stored, cited triage facts when preparing resolution input."""
    request = ResolveRequest.model_validate(request)
    gathered_facts = ()
    if request.triage and request.incident_id:
        if runner is None:
            raise ValueError('The stored triage evidence reader is required')
        cited = set(request.triage.evidence_refs)
        facts = []
        for item in runner.triage_facts(request, request.incident_id):
            fact = EvidenceItem.model_validate(item)
            if fact.reference in cited:
                facts.append(fact)
        gathered_facts = tuple(facts)
    return IndependentResolutionInput(
        request=request.model_copy(update={'triage': None}),
        gathered_facts=gathered_facts,
    )


def assemble_recovery_plan(request, incident_id, assessment, adapter, attempt_history=None):
    """Validate model intent against current evidence before approval."""
    request = ResolveRequest.model_validate(request)
    assessment = AgentAssessment.model_validate(assessment)
    if assessment.incident_id and assessment.incident_id != incident_id:
        raise ValueError('The resolution assessment belongs to another incident')
    if getattr(assessment, 'investigation_status', 'completed') == 'stopped':
        return _result(assessment, None, None, None)

    plan = RecoveryPlan.model_validate(
        adapter.prepare_plan(request, incident_id, assessment, attempt_history)
    )
    target_mismatch = (plan.target.dag_id, plan.target.task_id) != (request.dag_id, request.task_id)
    assessed_target = ActionTarget.model_validate(assessment.target) if assessment.target else None
    request_target_mismatch = request.target is not None and plan.target != request.target
    assessment_target_mismatch = assessed_target is not None and plan.target != assessed_target
    if plan.incident_id != incident_id or target_mismatch or request_target_mismatch or assessment_target_mismatch:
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
    error = 'Unknown pipeline type policy.' if policy is None else policy.plan_error(plan) if plan.executable else None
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
    """Store a plan and its assessment link in one foundation transaction."""
    if result.plan is None:
        return None
    assessment = result.model_assessment
    if not result.assessment_id or result.assessment_id != assessment.assessment_id:
        raise ValueError('The stored resolution assessment ID is required')
    if assessment.incident_id != result.plan.incident_id or not assessment.investigation_id:
        raise ValueError('The stored resolution assessment identity does not match the plan')
    if assessment.target != result.plan.target.model_dump(mode='json'):
        raise ValueError('The stored resolution assessment target does not match the plan')
    return worker.create_plan_with_assessment(result.plan, result.assessment_id)


def assessment_id_for_plan(worker, plan_id, version):
    """Read the assessment link from the shared exact-version plan result."""
    stored = worker.get_plan(plan_id, version)
    assessment_id = stored.get('assessment_id')
    if not isinstance(assessment_id, str) or not assessment_id:
        raise KeyError((plan_id, version))
    return assessment_id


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
