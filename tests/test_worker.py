import os
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from app.models import ActionTarget, PipelineEvent, TaskSnapshot
from app.store import Store
from app.worker import Worker


@pytest.fixture
def worker():
    store = Store(os.getenv('TEST_DATABASE_URL', 'postgresql://airflow:airflow@localhost:5432/airflow'), schema='test_core_' + uuid4().hex)
    store.initialize()
    yield Worker(store)
    store.drop_schema()


def target(**changes):
    values = dict(airflow_instance='local', dag_id='crm_sync', run_id='run_1', task_id='extract', observed_try_number=2)
    values.update(changes)
    return ActionTarget(**values)


def event(event_id='evt_1', **changes):
    values = dict(event_id=event_id, pipeline_id='pl_crm_sync', pipeline_type='batch_etl', timestamp=datetime(2026, 11, 30, 1, tzinfo=timezone.utc), status='failed', target=target())
    values.update(changes)
    return PipelineEvent(**values)


def test_native_retry_event_is_durable_and_duplicate_does_not_queue(worker):
    failure = event()
    snapshot = TaskSnapshot(target=target(), state='up_for_retry', native_retry_pending=True)
    first = worker.intake_event(failure, snapshot)
    duplicate = worker.intake_event(failure, snapshot)
    restored = Worker(worker.store).get_incident(first['incident_id'])
    assert duplicate['incident_id'] == first['incident_id']
    assert restored['status'] == 'native_retry'
    assert restored['events'][0]['retry_count'] is None
    assert restored['events'][0]['attempt_history'] is None
    assert worker.claim_job('worker') is None


def plan_for(worker, incident_id, plan_id='plan_1', version=1, **changes):
    from app.models import PlanOperation, RecoveryPlan
    values = dict(plan_id=plan_id, incident_id=incident_id, version=version, target=target(), executable=True, reasoning='The source recovered.', recovery_basis='upstream_recovered', operations=[PlanOperation(operation_id='rerun', kind='rerun_task', target=target(), expected_state='failed')])
    values.update(changes)
    return RecoveryPlan(**values)


def exhausted(worker):
    return worker.intake_event(event(), TaskSnapshot(target=target(), state='failed', native_retry_pending=False))


def test_saved_plan_and_repeated_approval_keep_exact_version_and_reviewer(worker):
    incident = exhausted(worker)
    worker.claim_job('investigator')
    plan = plan_for(worker, incident['incident_id'])
    worker.create_plan(plan)
    saved = worker.save_plan(plan.plan_id, plan.version)
    assert saved['status'] == 'saved'
    assert worker.get_incident(incident['incident_id'])['plans'][0]['status'] == 'saved'
    assert worker.claim_job('executor') is None
    approval = worker.approve_plan(plan.plan_id, plan.version, 'Alex')
    repeated = Worker(worker.store).approve_plan(plan.plan_id, plan.version, 'New name')
    assert repeated['approval'] == approval['approval']
    assert repeated['approval']['reviewer_name'] == 'Alex'
    assert repeated['plan']['operations'][0]['target']['run_id'] == 'run_1'
    job = worker.claim_job('executor')
    assert job['document'] == {'plan_id': 'plan_1', 'version': 1}
    assert worker.claim_job('other') is None


def test_expired_unused_approval_prevents_operation_submission(worker):
    from datetime import timedelta
    from app.worker import ConflictError
    incident = exhausted(worker)
    plan = plan_for(worker, incident['incident_id'])
    worker.create_plan(plan)
    now = datetime(2026, 11, 30, 1, tzinfo=timezone.utc)
    worker.approve_plan(plan.plan_id, plan.version, 'Alex', now=now)
    with pytest.raises(ConflictError, match='expired'):
        worker.begin_operation(plan.plan_id, plan.version, 'rerun', now=now + timedelta(minutes=31))


def test_unknown_operation_result_survives_restart_and_blocks_other_plan_versions(worker):
    from app.worker import ConflictError
    incident = exhausted(worker)
    plan = plan_for(worker, incident['incident_id'])
    worker.create_plan(plan)
    worker.approve_plan(plan.plan_id, plan.version, 'Alex')
    submitted = worker.begin_operation(plan.plan_id, plan.version, 'rerun')
    operation_key = submitted['operation']['operation_key']
    assert submitted['submit'] is True
    worker.finish_operation(operation_key, 'unknown', {'reason': 'Response lost'})
    duplicate = Worker(worker.store).begin_operation(plan.plan_id, plan.version, 'rerun')
    assert duplicate['submit'] is False
    assert duplicate['operation']['status'] == 'unknown'
    new_plan = plan_for(worker, incident['incident_id'], version=2)
    worker.create_plan(new_plan)
    worker.approve_plan(new_plan.plan_id, new_plan.version, 'Alex')
    with pytest.raises(ConflictError, match='active or uncertain'):
        worker.begin_operation(new_plan.plan_id, new_plan.version, 'rerun')
    worker.finish_operation(operation_key, 'succeeded', {'observed_state': 'running'})
    with pytest.raises(ConflictError, match='already has an approved recovery'):
        worker.begin_operation(new_plan.plan_id, new_plan.version, 'rerun')
    assert worker.prior_recovery(target(observed_try_number=3))[0]['status'] == 'succeeded'


def test_exhausted_event_contains_captured_prior_attempts_from_same_task_and_run(worker):
    first_target = target(observed_try_number=1)
    first = event('first', target=first_target)
    worker.intake_event(first, TaskSnapshot(target=first_target, state='up_for_retry', native_retry_pending=True))
    current = worker.intake_event(event('last'), TaskSnapshot(target=target(), state='failed', native_retry_pending=False))
    assert current['events'][-1]['attempt_history'][0]['try_number'] == 1
    assert current['events'][-1]['attempt_history'][0]['state'] == 'failed'
    other = worker.intake_event(event('other_run', target=target(run_id='run_2')), TaskSnapshot(target=target(run_id='run_2'), state='failed', native_retry_pending=False))
    assert other['events'][0]['attempt_history'] is None


def test_failed_approved_recovery_escalates_without_another_investigation(worker):
    incident = exhausted(worker)
    investigate = worker.claim_job('first')
    worker.finish_job(investigate['job_id'], 'first', investigate['delivery_attempts'])
    plan = plan_for(worker, incident['incident_id'])
    worker.create_plan(plan)
    worker.approve_plan(plan.plan_id, plan.version, 'Alex')
    job = worker.claim_job('executor')
    operation = worker.begin_operation(plan.plan_id, plan.version, 'rerun')['operation']
    worker.finish_operation(operation['operation_key'], 'succeeded', {'accepted': True})
    worker.finish_job(job['job_id'], 'executor', job['delivery_attempts'])
    next_target = target(observed_try_number=4)
    failed_recovery = worker.intake_event(event('recovery_failed', target=next_target), TaskSnapshot(target=next_target, state='failed', native_retry_pending=False))
    assert failed_recovery['status'] == 'escalated'
    assert worker.claim_job('again') is None


def test_concurrent_event_delivery_and_queue_claim_are_idempotent(worker):
    from concurrent.futures import ThreadPoolExecutor
    failure = event()
    snapshot = TaskSnapshot(target=target(), state='failed', native_retry_pending=False)
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda _: worker.intake_event(failure, snapshot), range(4)))
    assert len({result['incident_id'] for result in results}) == 1
    with ThreadPoolExecutor(max_workers=4) as pool:
        claims = list(pool.map(lambda index: worker.claim_job('worker_' + str(index)), range(4)))
    assert sum(claim is not None for claim in claims) == 1
    assert len(worker.get_incident(results[0]['incident_id'])['events']) == 1


def test_expired_queue_claim_can_resume_without_allowing_stale_completion(worker):
    from datetime import timedelta
    from app.worker import ConflictError
    exhausted(worker)
    now = datetime(2026, 11, 30, tzinfo=timezone.utc)
    first = worker.claim_job('stopped', lease_seconds=1, now=now)
    resumed = Worker(worker.store).claim_job('resumed', now=now + timedelta(seconds=2))
    assert resumed['job_id'] == first['job_id']
    assert resumed['delivery_attempts'] == 2
    with pytest.raises(ConflictError, match='no longer current'):
        worker.finish_job(first['job_id'], 'stopped', first['delivery_attempts'])


@pytest.mark.parametrize('changes,expected', [
    ({'pipeline_type': 'stream_consumer'}, 'escalated'),
    ({'error_code': 'SOURCE_CHECKSUM_FAILED'}, 'escalated'),
    ({'target': None}, 'needs_review'),
])
def test_unsafe_events_do_not_queue_investigation(worker, changes, expected):
    result = worker.intake_event(event(**changes), TaskSnapshot(target=target(), state='up_for_retry', native_retry_pending=True))
    assert result['status'] == expected
    assert worker.claim_job('worker') is None


def test_newer_successful_attempt_resolves_old_failure(worker):
    result = worker.intake_event(event(), TaskSnapshot(target=target(observed_try_number=3), state='success', native_retry_pending=False))
    assert result['status'] == 'resolved'
    assert worker.claim_job('worker') is None


def test_approval_rejects_unsupported_setting_changes(worker):
    from app.models import PlanOperation
    from app.worker import ConflictError
    incident = exhausted(worker)
    operation = PlanOperation(operation_id='setting', kind='set_variable', target=target(), setting_key='admin_password', setting_exists=True, expected_value='old', new_value='new')
    plan = plan_for(worker, incident['incident_id'], operations=[operation])
    worker.create_plan(plan)
    with pytest.raises(ConflictError, match='permitted'):
        worker.approve_plan(plan.plan_id, plan.version, 'Alex')


def test_urgent_corruption_policy_cannot_be_overridden_by_a_plan(worker):
    from app.worker import ConflictError
    incident = worker.intake_event(event(error_code='SOURCE_CHECKSUM_FAILED'))
    plan = plan_for(worker, incident['incident_id'])
    worker.create_plan(plan)
    with pytest.raises(ConflictError, match='corruption'):
        worker.approve_plan(plan.plan_id, plan.version, 'Alex')


def test_setting_create_and_cross_plan_setting_lock_keep_absence_precondition(worker):
    from app.models import PlanOperation
    from app.worker import ConflictError
    first_target = target(dag_id='web_analytics', task_id='aggregate_metrics')
    first_event = event('setting_first', pipeline_id='pl_web_analytics', target=first_target)
    first_incident = worker.intake_event(first_event)
    setting = PlanOperation(operation_id='setting', kind='set_variable', target=first_target, setting_key='web_analytics_user_column', setting_exists=False, expected_value=None, new_value='user_id')
    first_plan = plan_for(worker, first_incident['incident_id'], target=first_target, operations=[setting])
    worker.create_plan(first_plan)
    worker.approve_plan(first_plan.plan_id, first_plan.version, 'Alex')
    operation = worker.begin_operation(first_plan.plan_id, first_plan.version, 'setting')['operation']
    assert operation['operation']['setting_exists'] is False
    assert operation['operation']['expected_value'] is None
    second_target = target(dag_id='web_analytics', task_id='write_summary', observed_try_number=0)
    second_incident = worker.intake_event(event('setting_second', pipeline_id='pl_web_analytics', target=second_target))
    second_setting = setting.model_copy(update={'target': second_target})
    second_plan = plan_for(worker, second_incident['incident_id'], plan_id='other', target=second_target, operations=[second_setting])
    worker.create_plan(second_plan)
    worker.approve_plan(second_plan.plan_id, second_plan.version, 'Alex')
    with pytest.raises(ConflictError, match='active or uncertain'):
        worker.begin_operation(second_plan.plan_id, second_plan.version, 'setting')


def test_event_context_excludes_future_attempts_and_credentials(worker, monkeypatch):
    from datetime import timedelta
    from app.models import AttemptRecord
    monkeypatch.setenv('LLM_API_KEY', 'sensitive-key-value')
    now = datetime(2026, 11, 30, 1, tzinfo=timezone.utc)
    future = event('future', target=target(observed_try_number=1), timestamp=now + timedelta(hours=1), attempt_history=[AttemptRecord(try_number=1, state='failed', observed_at=now + timedelta(hours=1))])
    worker.intake_event(future)
    current = event('current', timestamp=now, error_message='Provider rejected sensitive-key-value', metadata={'airflow_password': 'secret', 'tokens_used': 17})
    incident = worker.intake_event(current)
    current_record = incident['events'][-1]
    assert current_record['attempt_history'] is None
    assert current_record['error_message'] == 'Provider rejected [REDACTED]'
    assert current_record['metadata']['airflow_password'] == '[REDACTED]'
    assert current_record['metadata']['tokens_used'] == 17
