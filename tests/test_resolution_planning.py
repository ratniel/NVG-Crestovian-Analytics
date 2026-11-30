from types import SimpleNamespace

from app.airflow import AirflowAdapter
from app.models import ActionTarget, ResolveRequest


def target():
    return ActionTarget(
        airflow_instance='local',
        dag_id='report_export',
        run_id='manual__2026-12-01',
        task_id='publish_report',
        observed_try_number=1,
    )


class NoRecoveryReadAdapter(AirflowAdapter):
    def resolve_target(self, request):
        return request.target

    def task_definitions(self, selected):
        raise AssertionError('Skip must not collect recovery evidence')


def test_skip_assessment_is_preserved_without_recovery_reads():
    request = ResolveRequest(
        dag_id='report_export',
        task_id='publish_report',
        pipeline_type='report_export',
        target=target(),
    )
    assessment = SimpleNamespace(
        action='skip',
        reasoning='The export deadline passed and manual handling applies.',
        evidence_refs=['catalog:pl_report_export'],
        missing_evidence=[],
    )

    plan = NoRecoveryReadAdapter().prepare_plan(request, 'incident-1', assessment)

    assert plan.action == 'skip'
    assert plan.proposed_action == 'skip'
    assert plan.executable is False
    assert plan.operations == []
    assert plan.triage is None


def test_escalate_assessment_is_preserved_without_recovery_reads():
    request = ResolveRequest(
        dag_id='report_export',
        task_id='publish_report',
        pipeline_type='report_export',
        target=target(),
    )
    assessment = SimpleNamespace(
        action='escalate',
        reasoning='Output completeness is not established.',
        evidence_refs=['event:failure-2'],
        missing_evidence=['Source completeness'],
    )

    plan = NoRecoveryReadAdapter().prepare_plan(request, 'incident-2', assessment)

    assert plan.action == 'escalate'
    assert plan.proposed_action == 'escalate'
    assert plan.status == 'assessed'
    assert plan.executable is False
    assert plan.operations == []


def test_plan_preparation_resolves_the_exact_target_once():
    request = ResolveRequest(
        dag_id='report_export',
        task_id='publish_report',
        pipeline_type='report_export',
    )
    assessment = SimpleNamespace(
        action='retry',
        reasoning='The current evidence supports another attempt.',
        evidence_refs=['event:failure-3'],
        missing_evidence=[],
    )

    class CountingAdapter(AirflowAdapter):
        calls = 0

        def resolve_target(self, selected_request):
            self.calls += 1
            return target()

    adapter = CountingAdapter()
    adapter.prepare_plan(request, 'incident-3', assessment)

    assert adapter.calls == 1
