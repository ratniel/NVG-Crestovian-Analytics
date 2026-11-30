import pytest

from app.agents.runtime import AgentAssessment
from app.domain.models import ActionTarget, PlanOperation, RecoveryPlan, ResolveRequest, TriageDecision
from app.workflows.resolution import (
    ResolutionResult,
    assemble_recovery_plan,
    assessment_id_for_plan,
    independent_resolution_request,
    store_resolution_result,
)


def target():
    return ActionTarget(
        airflow_instance='local',
        dag_id='crm_sync',
        run_id='scheduled__2026-12-01',
        task_id='extract_from_salesforce',
        observed_try_number=3,
    )


def request():
    selected = target()
    return ResolveRequest(
        dag_id=selected.dag_id,
        task_id=selected.task_id,
        pipeline_id='pl_crm_sync',
        pipeline_type='batch_etl',
        target=selected,
    )


def test_unverified_retry_keeps_model_decision_and_adds_manual_remediation():
    assessment = AgentAssessment(
        action='retry',
        reasoning='Earlier attempts recovered, but current recovery is unverified.',
        confidence='medium',
        evidence_refs=['event:failure-1'],
        missing_evidence=[],
    )

    class Adapter:
        def prepare_plan(self, selected_request, incident_id, selected_assessment, attempt_history=None):
            return RecoveryPlan(
                plan_id='plan-1',
                incident_id=incident_id,
                target=selected_request.target,
                action='escalate',
                proposed_action='retry',
                reasoning=selected_assessment.reasoning,
                executable=False,
                missing_evidence=['Current upstream recovery is unknown.'],
            )

    result = assemble_recovery_plan(request(), 'incident-1', assessment, Adapter())

    assert result.model_assessment.action == 'retry'
    assert result.policy_decision == 'escalate'
    assert result.policy_reason
    assert result.plan.proposed_action == 'retry'
    assert result.plan.executable is False
    assert result.plan.operations
    assert all(operation.kind == 'manual' for operation in result.plan.operations)
    assert 'establish a verified repair or upstream recovery' in result.plan.operations[0].description.lower()


def test_verified_variable_repair_keeps_retry_as_the_proposed_plan_action():
    from tests.test_airflow import target as web_target, web_backend

    selected = web_target()
    selected_request = ResolveRequest(
        dag_id=selected.dag_id,
        task_id=selected.task_id,
        pipeline_id='pl_web_analytics',
        pipeline_type='batch_etl',
        target=selected,
    )
    assessment = AgentAssessment(
        action='retry',
        reasoning='The live setting and schema support this repair.',
        confidence='high',
        evidence_refs=['evidence:schema:1'],
        missing_evidence=[],
    )
    backend, _ = web_backend()

    result = assemble_recovery_plan(selected_request, 'incident-2', assessment, backend)

    assert result.model_assessment.action == 'retry'
    assert result.policy_decision == 'retry'
    assert result.policy_reason is None
    assert result.plan.action == 'retry'
    assert result.plan.proposed_action == 'retry'
    assert result.plan.status == 'pending_approval'
    assert result.plan.executable is True


def test_resolution_request_does_not_forward_triage_conclusions():
    selected = target()
    request_with_triage = ResolveRequest(
        dag_id=selected.dag_id,
        task_id=selected.task_id,
        pipeline_id='pl_crm_sync',
        pipeline_type='batch_etl',
        target=selected,
        triage=TriageDecision(
            event_id='event-1',
            action='skip',
            reasoning='A stale conclusion must not guide this investigation.',
            confidence='high',
            cause='unverified cause',
        ),
    )

    independent = independent_resolution_request(request_with_triage)

    assert independent.target == selected
    assert independent.triage is None


def test_plan_for_another_run_is_rejected_before_it_can_reach_review():
    selected_request = request()
    wrong_target = selected_request.target.model_copy(update={'run_id': 'another-run'})
    assessment = AgentAssessment(
        action='retry',
        reasoning='The evidence supports another attempt.',
        confidence='medium',
        evidence_refs=['event:failure-1'],
        missing_evidence=[],
    )

    class Adapter:
        def prepare_plan(self, selected_request, incident_id, selected_assessment, attempt_history=None):
            return RecoveryPlan(
                plan_id='plan-wrong-target',
                incident_id=incident_id,
                target=wrong_target,
                reasoning=selected_assessment.reasoning,
            )

    with pytest.raises(ValueError, match='selected incident target'):
        assemble_recovery_plan(selected_request, 'incident-1', assessment, Adapter())


def test_stopped_investigation_does_not_create_a_diagnostic_plan():
    assessment = AgentAssessment(
        action='escalate',
        reasoning='The investigation stopped before a valid assessment.',
        confidence='low',
        evidence_refs=['event:failure-1'],
        missing_evidence=['validated agent assessment'],
    ).model_copy(update={'investigation_status': 'stopped'})

    class Adapter:
        def prepare_plan(self, *args, **kwargs):
            raise AssertionError('A stopped investigation has no plan')

    result = assemble_recovery_plan(request(), 'incident-1', assessment, Adapter())

    assert result.model_assessment.investigation_status == 'stopped'
    assert result.policy_decision is None
    assert result.plan is None


def test_plan_version_links_to_its_stored_assessment_id():
    assessment = AgentAssessment(
        action='skip',
        reasoning='The pipeline is retired.',
        confidence='high',
        evidence_refs=['catalog:pl_crm_sync'],
        missing_evidence=[],
    )
    plan = RecoveryPlan(
        plan_id='plan-linked',
        incident_id='incident-linked',
        target=target(),
        action='skip',
        proposed_action='skip',
        reasoning=assessment.reasoning,
    )
    result = ResolutionResult(
        model_assessment=assessment,
        policy_decision='skip',
        policy_reason=None,
        plan=plan,
        assessment_id='assessment-7',
    )

    class Worker:
        def __init__(self):
            self.plan = None
            self.activity = []

        def create_plan(self, selected_plan):
            self.plan = selected_plan.model_dump(mode='json')
            return self.plan

        def get_plan(self, plan_id, version):
            return {'plan': self.plan}

        def get_incident(self, incident_id):
            return {'activity': self.activity}

        def record_activity(self, incident_id, document):
            self.activity.append(document)

    worker = Worker()

    assert store_resolution_result(worker, result) is True
    assert store_resolution_result(worker, result) is False
    assert assessment_id_for_plan(worker, 'plan-linked', 1) == 'assessment-7'
    assert worker.activity == [
        {
            'kind': 'resolution_plan_assessment',
            'plan_id': 'plan-linked',
            'version': 1,
            'assessment_id': 'assessment-7',
        }
    ]
