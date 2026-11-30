from app.domain.models import ActionTarget, PlanOperation, RecoveryPlan
from app.workflows.recovery import RecoveryExecutor


def test_repair_without_exact_task_rerun_does_not_claim_recovery():
    target = ActionTarget(
        airflow_instance='local',
        dag_id='web_analytics',
        run_id='run-1',
        task_id='aggregate_metrics',
        observed_try_number=4,
    )
    plan = RecoveryPlan(
        plan_id='plan-1',
        incident_id='incident-1',
        pipeline_type='batch_etl',
        target=target,
        action='retry',
        proposed_action='retry',
        executable=True,
        reasoning='The setting repair is verified.',
        recovery_basis='verified_repair',
        operations=[
            PlanOperation(
                operation_id='repair',
                kind='set_variable',
                target=target,
                setting_key='web_analytics_user_column',
                setting_exists=False,
                expected_value=None,
                new_value='user_id',
            )
        ],
    )

    class Worker:
        def get_plan(self, plan_id, version):
            return {'plan': plan.model_dump(mode='json')}

        def update_incident(self, incident_id, status, reason=None, **values):
            return {'incident_id': incident_id, 'status': status, 'reason': reason, **values}

    class Adapter:
        def snapshot(self, selected):
            raise AssertionError('No task was rerun')

        def run_state(self, selected):
            raise AssertionError('No task result can be verified')

    result = RecoveryExecutor(Worker(), Adapter()).verify('plan-1', 1)

    assert result['status'] == 'needs_review'
    assert 'task rerun' in result['reason']
