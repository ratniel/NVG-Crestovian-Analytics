import os
from uuid import uuid4

import pytest

from app.models import PipelineEvent, TaskSnapshot
from app.recovery import RecoveryExecutor
from app.store import Store
from app.worker import Worker
from tests.test_airflow import target, web_backend


@pytest.fixture
def worker():
    store = Store(os.getenv('TEST_DATABASE_URL', 'postgresql://airflow:airflow@localhost:5432/airflow'), schema='test_airflow_' + uuid4().hex)
    store.initialize()
    yield Worker(store)
    store.drop_schema()


def stored_plan(worker):
    backend, _ = web_backend()
    event = PipelineEvent(event_id='failure', pipeline_id='pl_web_analytics', pipeline_type='batch_etl', timestamp='2026-11-30T00:00:00Z', status='failed', target=target())
    incident = worker.intake_event(event, TaskSnapshot(target=target(), state='failed', native_retry_pending=False))
    plan = backend.prepare_plan({'dag_id': 'web_analytics', 'task_id': 'aggregate_metrics', 'target': target()}, incident['incident_id'])
    worker.create_plan(plan)
    return plan


def test_executor_requires_stored_approval_before_any_write(worker):
    backend, requests = web_backend()
    plan = stored_plan(worker)
    result = RecoveryExecutor(worker, backend).execute(plan.plan_id, plan.version)
    assert result['status'] == 'needs_review'
    assert not any(request['dry_run'] is False for request in requests)
    assert worker.get_incident(plan.incident_id)['operations'] == []


class RecoveryAirflow:
    def __init__(self):
        self.setting = {'key': 'web_analytics_user_column', 'exists': False, 'value': None}
        self.states = {'extract_raw_events': ('success', 1), 'aggregate_metrics': ('failed', 4), 'write_summary': ('upstream_failed', 0)}
        self.writes = []
        self.lost_response = False
        self.apply_before_timeout = False
        self.run_status = 'running'

    def snapshot(self, selected):
        state, attempt = self.states[selected.task_id]
        return TaskSnapshot(target=selected.model_copy(update={'observed_try_number': attempt}), state=state, native_retry_pending=state == 'up_for_retry')

    def variable(self, key=None):
        return self.setting.copy()

    def schema_columns(self):
        return {'columns': [{'column_name': 'user_id', 'data_type': 'text'}]}

    def task_definitions(self, selected):
        backend, _ = web_backend()
        return backend.task_definitions(selected)

    def preview_clear(self, selected):
        return {'task_ids': [task.task_id for task in selected], 'dry_run': True}

    def submit_operation(self, operation):
        import httpx
        self.writes.append(operation.kind + ':' + operation.target.task_id)
        if self.lost_response and not self.apply_before_timeout:
            raise httpx.ReadTimeout('response lost')
        if operation.kind == 'set_variable':
            self.setting.update(exists=True, value=operation.new_value)
        else:
            self.states[operation.target.task_id] = ('queued', operation.target.observed_try_number)
        if self.lost_response:
            self.lost_response = False
            raise httpx.ReadTimeout('response lost')
        return {'accepted': True, 'target': operation.target.model_dump(mode='json')}

    def run_state(self, selected):
        return {'state': self.run_status}

    def output_evidence(self, selected):
        return {'available': True, 'output': {'buckets_written': 12}, 'source_completeness': 'unknown'}


def test_executor_repairs_before_exact_clears_and_does_not_claim_recovery(worker):
    plan = stored_plan(worker)
    worker.approve_plan(plan.plan_id, plan.version, 'Synthetic reviewer')
    backend = RecoveryAirflow()
    executor = RecoveryExecutor(worker, backend)
    result = executor.execute(plan.plan_id, plan.version)
    assert result['status'] == 'verifying'
    assert backend.writes == ['set_variable:aggregate_metrics', 'rerun_task:aggregate_metrics', 'rerun_task:write_summary']
    assert len(result['operations']) == 3
    assert all(record['status'] == 'succeeded' for record in result['operations'])
    assert executor.execute(plan.plan_id, plan.version)['status'] == 'verifying'
    assert len(backend.writes) == 3


def test_worker_defers_callback_commit_race_then_investigates_with_history(worker):
    from app.airflow_worker import AirflowWorker
    backend = RecoveryAirflow()
    backend.states['aggregate_metrics'] = ('running', 4)
    calls = []
    service = AirflowWorker(worker, backend, investigator=lambda event, incident: calls.append(event))
    event = PipelineEvent(event_id='race', pipeline_id='pl_web_analytics', pipeline_type='batch_etl', timestamp='2026-11-30T00:00:00Z', status='failed', target=target())
    incident = service.capture(event)
    assert len(incident['events']) == 1
    assert calls == []
    backend.states['aggregate_metrics'] = ('failed', 4)
    service.run_once('test')
    assert len(calls) == 0
    service.run_once('test')
    assert len(calls) == 1
    assert calls[0].target.observed_try_number == 4


def test_timeout_keeps_unknown_intent_and_restart_never_resubmits(worker):
    plan = stored_plan(worker)
    worker.approve_plan(plan.plan_id, plan.version, 'Synthetic reviewer')
    backend = RecoveryAirflow()
    backend.lost_response = True
    result = RecoveryExecutor(worker, backend).execute(plan.plan_id, plan.version)
    assert result['status'] == 'needs_review'
    assert result['operations'][0]['status'] == 'unknown'
    assert RecoveryExecutor(Worker(worker.store), backend).execute(plan.plan_id, plan.version)['status'] == 'needs_review'
    assert backend.writes == ['set_variable:aggregate_metrics']


def test_lost_successful_setting_response_is_reconciled_before_remaining_writes(worker):
    plan = stored_plan(worker)
    worker.approve_plan(plan.plan_id, plan.version, 'Synthetic reviewer')
    backend = RecoveryAirflow()
    backend.lost_response = True
    backend.apply_before_timeout = True
    result = RecoveryExecutor(worker, backend).execute(plan.plan_id, plan.version)
    assert result['status'] == 'verifying'
    assert len(backend.writes) == 3
    assert result['operations'][0]['result']['reconciled'] is True


def test_changed_state_and_changed_setting_block_all_writes(worker):
    plan = stored_plan(worker)
    worker.approve_plan(plan.plan_id, plan.version, 'Synthetic reviewer')
    backend = RecoveryAirflow()
    backend.states['write_summary'] = ('success', 1)
    assert RecoveryExecutor(worker, backend).execute(plan.plan_id, plan.version)['status'] == 'needs_review'
    assert backend.writes == []
    backend.states['write_summary'] = ('upstream_failed', 0)
    backend.setting.update(exists=True, value='unexpected')
    assert RecoveryExecutor(worker, backend).execute(plan.plan_id, plan.version)['status'] == 'needs_review'
    assert backend.writes == []


def test_verification_waits_for_native_cycle_and_escalates_failure_without_write(worker):
    plan = stored_plan(worker)
    worker.approve_plan(plan.plan_id, plan.version, 'Synthetic reviewer')
    backend = RecoveryAirflow()
    executor = RecoveryExecutor(worker, backend)
    executor.execute(plan.plan_id, plan.version)
    backend.states['aggregate_metrics'] = ('up_for_retry', 5)
    assert executor.verify(plan.plan_id, plan.version)['status'] == 'verifying'
    backend.states['aggregate_metrics'] = ('failed', 8)
    assert executor.verify(plan.plan_id, plan.version)['status'] == 'escalated'
    assert len(backend.writes) == 3


def test_native_retry_and_stale_callback_do_not_call_investigator(worker):
    from app.airflow_worker import AirflowWorker
    backend = RecoveryAirflow()
    calls = []
    service = AirflowWorker(worker, backend, investigator=lambda *args: calls.append(args))
    event = PipelineEvent(event_id='native', pipeline_id='pl_web_analytics', pipeline_type='batch_etl', timestamp='2026-11-30T00:00:00Z', status='failed', target=target())
    backend.states['aggregate_metrics'] = ('up_for_retry', 4)
    assert service.capture(event)['status'] == 'native_retry'
    assert service.run_once('test') is None
    backend.states['aggregate_metrics'] = ('failed', 5)
    assert service.capture(event.model_copy(update={'event_id': 'late'}))['status'] == 'stale'
    assert service.run_once('test') is None
    assert calls == []


def test_out_of_order_callback_preserves_exhausted_current_attempt_and_history(worker):
    from app.airflow_worker import AirflowWorker
    backend = RecoveryAirflow()
    calls = []
    service = AirflowWorker(worker, backend, investigator=lambda event, incident: calls.append(event))
    newest = PipelineEvent(event_id='attempt4', pipeline_id='pl_web_analytics', pipeline_type='batch_etl', timestamp='2026-11-30T00:04:00Z', status='failed', target=target())
    current = service.capture(newest)
    older = newest.model_copy(update={'event_id': 'attempt1', 'timestamp': newest.timestamp.replace(minute=1), 'target': target(observed_try_number=1)})
    received = service.capture(older)
    assert received['target']['observed_try_number'] == 4
    assert received['status'] == 'queued'
    service.run_once('test')
    assert len(calls) == 1
    assert calls[0].target.observed_try_number == 4
    assert calls[0].attempt_history[0].try_number == 1


def test_changed_deployed_retry_settings_block_all_writes(worker):
    plan = stored_plan(worker)
    worker.approve_plan(plan.plan_id, plan.version, 'Synthetic reviewer')
    class ChangedDeployment(RecoveryAirflow):
        def task_definitions(self, selected):
            definitions = super().task_definitions(selected)
            definitions[1]['retries'] = 99
            return definitions
    backend = ChangedDeployment()
    result = RecoveryExecutor(worker, backend).execute(plan.plan_id, plan.version)
    assert result['status'] == 'needs_review'
    assert backend.writes == []


def test_concurrent_executor_delivery_submits_each_operation_once(worker):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    plan = stored_plan(worker)
    worker.approve_plan(plan.plan_id, plan.version, 'Synthetic reviewer')
    backend = RecoveryAirflow()
    barrier = Barrier(2)
    def execute():
        barrier.wait()
        return RecoveryExecutor(Worker(worker.store), backend).execute(plan.plan_id, plan.version)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: execute(), range(2)))
    assert [result['status'] for result in results] == ['verifying', 'verifying']
    assert len(backend.writes) == 3
    assert len(worker.get_incident(plan.incident_id)['operations']) == 3


def test_repair_validation_failure_stops_before_any_clear(worker):
    plan = stored_plan(worker)
    worker.approve_plan(plan.plan_id, plan.version, 'Synthetic reviewer')
    class InvalidRepair(RecoveryAirflow):
        def schema_columns(self):
            return {'columns': [{'column_name': 'different_column', 'data_type': 'text'}]}
    backend = InvalidRepair()
    result = RecoveryExecutor(worker, backend).execute(plan.plan_id, plan.version)
    assert result['status'] == 'needs_review'
    assert backend.writes == ['set_variable:aggregate_metrics']


def test_preserved_extraction_change_stops_before_any_write(worker):
    plan = stored_plan(worker)
    worker.approve_plan(plan.plan_id, plan.version, 'Synthetic reviewer')
    backend = RecoveryAirflow()
    backend.states['extract_raw_events'] = ('failed', 2)
    assert RecoveryExecutor(worker, backend).execute(plan.plan_id, plan.version)['status'] == 'needs_review'
    assert backend.writes == []


def test_unknown_clear_response_holds_task_and_restart_does_not_resend(worker):
    import httpx
    plan = stored_plan(worker)
    worker.approve_plan(plan.plan_id, plan.version, 'Synthetic reviewer')
    class LostClear(RecoveryAirflow):
        def submit_operation(self, operation):
            if operation.kind == 'rerun_task':
                self.writes.append(operation.kind + ':' + operation.target.task_id)
                raise httpx.ReadTimeout('clear response lost')
            return super().submit_operation(operation)
    backend = LostClear()
    executor = RecoveryExecutor(worker, backend)
    result = executor.execute(plan.plan_id, plan.version)
    assert result['status'] == 'needs_review'
    assert result['operations'][1]['status'] == 'unknown'
    assert executor.execute(plan.plan_id, plan.version)['status'] == 'needs_review'
    assert backend.writes == ['set_variable:aggregate_metrics', 'rerun_task:aggregate_metrics']


def test_accepted_clear_with_lost_response_reconciles_null_state(worker):
    import httpx
    plan = stored_plan(worker)
    worker.approve_plan(plan.plan_id, plan.version, 'Synthetic reviewer')
    class AcceptedClear(RecoveryAirflow):
        def submit_operation(self, operation):
            if operation.kind == 'rerun_task' and operation.target.task_id == 'aggregate_metrics':
                self.writes.append(operation.kind + ':' + operation.target.task_id)
                self.states[operation.target.task_id] = ('none', operation.target.observed_try_number)
                raise httpx.ReadTimeout('clear response lost')
            return super().submit_operation(operation)
    backend = AcceptedClear()
    result = RecoveryExecutor(worker, backend).execute(plan.plan_id, plan.version)
    assert result['status'] == 'verifying'
    assert result['operations'][1]['result']['reconciled'] is True
    assert len(backend.writes) == 3


def test_late_corruption_callback_escalates_without_replacing_current_target(worker):
    from app.airflow_worker import AirflowWorker
    backend = RecoveryAirflow()
    calls = []
    service = AirflowWorker(worker, backend, investigator=lambda *args: calls.append(args))
    newest = PipelineEvent(event_id='current', pipeline_id='pl_web_analytics', pipeline_type='batch_etl', timestamp='2026-11-30T00:04:00Z', status='failed', target=target())
    service.capture(newest)
    older = newest.model_copy(update={'event_id': 'corrupt', 'error_code': 'CHECKSUM_MISMATCH', 'timestamp': newest.timestamp.replace(minute=1), 'target': target(observed_try_number=1)})
    incident = service.capture(older)
    assert incident['target']['observed_try_number'] == 4
    assert incident['status'] == 'escalated'
    service.run_once('test')
    assert calls == []
