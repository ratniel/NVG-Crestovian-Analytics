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
            return {
                'plan': plan.model_dump(mode='json'),
                'approval': {'plan_id': plan_id, 'version': version, 'target': target.model_dump(mode='json')},
            }

        def get_operation(self, operation_key):
            return {
                'plan_id': plan.plan_id,
                'version': plan.version,
                'incident_id': plan.incident_id,
                'operation': plan.operations[0].model_dump(mode='json'),
                'status': 'succeeded',
                'result': {'accepted': True},
            }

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


def test_verification_requires_the_exact_stored_approval():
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
        target=target,
        action='retry',
        executable=True,
        reasoning='The upstream service recovered.',
        recovery_basis='upstream_recovered',
        operations=[
            PlanOperation(
                operation_id='rerun',
                kind='rerun_task',
                target=target,
                expected_state='failed',
            )
        ],
    )

    class Worker:
        def get_plan(self, plan_id, version):
            assert (plan_id, version) == ('plan-1', 1)
            return {'plan': plan.model_dump(mode='json'), 'approval': None}

        def update_incident(self, incident_id, status, reason=None, **values):
            return {'incident_id': incident_id, 'status': status, 'reason': reason, **values}

    class Adapter:
        def snapshot(self, selected):
            raise AssertionError('Unapproved recovery must not be confirmed')

    result = RecoveryExecutor(Worker(), Adapter()).verify('plan-1', 1)

    assert result['status'] == 'needs_review'
    assert 'approval' in result['reason']


def test_verification_requires_a_success_result_for_each_exact_operation():
    target = ActionTarget(
        airflow_instance='local',
        dag_id='web_analytics',
        run_id='run-1',
        task_id='aggregate_metrics',
        observed_try_number=4,
    )
    operation = PlanOperation(
        operation_id='rerun',
        kind='rerun_task',
        target=target,
        expected_state='failed',
    )
    plan = RecoveryPlan(
        plan_id='plan-1',
        incident_id='incident-1',
        target=target,
        action='retry',
        executable=True,
        reasoning='The upstream service recovered.',
        recovery_basis='upstream_recovered',
        operations=[operation],
    )

    class Worker:
        def get_plan(self, plan_id, version):
            return {
                'plan': plan.model_dump(mode='json'),
                'approval': {'plan_id': plan_id, 'version': version, 'target': target.model_dump(mode='json')},
            }

        def get_operation(self, operation_key):
            raise KeyError(operation_key)

        def update_incident(self, incident_id, status, reason=None, **values):
            return {'incident_id': incident_id, 'status': status, 'reason': reason, **values}

        def model_calls(self, *args):
            raise AssertionError('Recovery verification must not call a model')

    class Adapter:
        def snapshot(self, selected):
            raise AssertionError('Missing operation result must stop verification')

    result = RecoveryExecutor(Worker(), Adapter()).verify('plan-1', 1)

    assert result['status'] == 'needs_review'
    assert 'operation result' in result['reason']


def test_verification_uses_exact_approved_plan_and_saved_operation_result():
    target = ActionTarget(
        airflow_instance='local',
        dag_id='web_analytics',
        run_id='run-1',
        task_id='aggregate_metrics',
        observed_try_number=4,
    )
    operation = PlanOperation(
        operation_id='rerun',
        kind='rerun_task',
        target=target,
        expected_state='failed',
    )
    plan = RecoveryPlan(
        plan_id='plan-1',
        incident_id='incident-1',
        target=target,
        action='retry',
        executable=True,
        reasoning='The upstream service recovered.',
        recovery_basis='upstream_recovered',
        operations=[operation],
    )

    class Worker:
        def get_plan(self, plan_id, version):
            assert (plan_id, version) == ('plan-1', 1)
            return {
                'plan': plan.model_dump(mode='json'),
                'approval': {'plan_id': plan_id, 'version': version, 'target': target.model_dump(mode='json')},
            }

        def get_operation(self, operation_key):
            assert operation_key == '["plan-1",1,"rerun"]'
            return {
                'plan_id': plan.plan_id,
                'version': plan.version,
                'incident_id': plan.incident_id,
                'operation': operation.model_dump(mode='json'),
                'status': 'succeeded',
                'result': {'accepted': True},
            }

        def update_incident(self, incident_id, status, reason=None, **values):
            return {'incident_id': incident_id, 'status': status, 'reason': reason, **values}

        def model_calls(self, *args):
            raise AssertionError('Recovery verification must not call a model')

    class Adapter:
        def snapshot(self, selected):
            assert selected == target
            from app.domain.models import TaskSnapshot
            return TaskSnapshot(target=target, state='success')

        def run_state(self, selected):
            assert selected == target
            return {'state': 'success'}

        def output_evidence(self, selected):
            assert selected == target
            return {'output': {'rows_queried': 5}}

    result = RecoveryExecutor(Worker(), Adapter()).verify('plan-1', 1)

    assert result['status'] == 'resolved'
    assert result['verification_status'] == 'task_recovery_observed'
