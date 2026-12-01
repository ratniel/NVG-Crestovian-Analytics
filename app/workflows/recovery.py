"""Execute stored operations and check recovery without another reset."""
import json

import httpx

from app.integrations.airflow import AirflowEvidenceError, definition_fingerprint
from app.domain.models import RecoveryPlan
from app.domain.policy import get_policy
from app.storage.worker import ConflictError


class RecoveryExecutor:
    def __init__(self, worker, adapter):
        self.worker = worker
        self.adapter = adapter

    def _needs_review(self, plan, reason):
        return self.worker.update_incident(plan.incident_id, 'needs_review', reason=reason)

    def _operation_record(self, plan, operation):
        key = json.dumps([plan.plan_id, plan.version, operation.operation_id], separators=(',', ':'))
        try:
            return self.worker.get_operation(key)
        except KeyError:
            return None

    def _check_task(self, operation):
        snapshot = self.adapter.snapshot(operation.target)
        if snapshot.target != operation.target or snapshot.state != operation.expected_state:
            raise AirflowEvidenceError('The approved task attempt or state changed')

    def _check_setting(self, operation):
        current = self.adapter.variable(operation.setting_key)
        if (current['exists'], current['value']) != (operation.setting_exists, operation.expected_value):
            raise AirflowEvidenceError('The approved setting precondition changed')

    def _check_deployment(self, plan):
        if plan.preconditions is None:
            raise AirflowEvidenceError('The approved deployment preconditions are missing')
        definitions = self.adapter.task_definitions(plan.target)
        if definition_fingerprint(definitions) != definition_fingerprint(plan.preconditions.task_definitions):
            raise AirflowEvidenceError('The deployed task or retry settings changed')
        for preserved in plan.preconditions.preserved_tasks:
            current = self.adapter.snapshot(preserved.target)
            if current.target != preserved.target or current.state != preserved.state:
                raise AirflowEvidenceError('The preserved successful task changed')

    def _validate_repair(self, plan):
        settings = [operation for operation in plan.operations if operation.kind == 'set_variable']
        if plan.recovery_basis != 'verified_repair' or not settings:
            raise AirflowEvidenceError('No independently verifiable repair is in this plan')
        columns = self.adapter.schema_columns()['columns']
        for operation in settings:
            current = self.adapter.variable(operation.setting_key)
            if not current['exists'] or current['value'] != operation.new_value:
                raise AirflowEvidenceError('The repair did not pass the live setting check')
            if operation.new_value not in {row['column_name'] for row in columns}:
                raise AirflowEvidenceError('The repair did not pass the live schema check')

    def _reconcile(self, record):
        operation = record['operation']
        from app.domain.models import PlanOperation
        operation = PlanOperation.model_validate(operation)
        proved = False
        observation = {}
        try:
            if operation.kind == 'set_variable':
                observation = self.adapter.variable(operation.setting_key)
                proved = observation['exists'] and observation['value'] == operation.new_value
            elif operation.kind == 'rerun_task':
                snapshot = self.adapter.snapshot(operation.target)
                observation = snapshot.model_dump(mode='json')
                proved = snapshot.target.observed_try_number > operation.target.observed_try_number or snapshot.state in {'none', 'scheduled', 'queued', 'running', 'up_for_retry', 'success'}
        except AirflowEvidenceError:
            observation = {'available': False}
        status = 'succeeded' if proved else 'unknown'
        return self.worker.finish_operation(record['operation_key'], status, {'reconciled': True, 'target': operation.target.model_dump(mode='json'), 'observation': observation})

    def execute(self, plan_id, version):
        stored = self.worker.get_plan(plan_id, version)
        plan = RecoveryPlan.model_validate(stored['plan'])
        policy = get_policy(plan.pipeline_type)
        if stored['approval'] is None or policy is None:
            return self._needs_review(plan, 'Stored approval and known policy are required')
        error = policy.plan_error(plan)
        if error:
            return self._needs_review(plan, error)
        keys = [operation.resource_key() for operation in plan.operations]
        try:
            with self.worker.operation_guard(keys):
                records = {operation.operation_id: self._operation_record(plan, operation) for operation in plan.operations}
                for operation in plan.operations:
                    record = records[operation.operation_id]
                    if record and record['status'] in {'submitted', 'unknown'}:
                        record = self._reconcile(record)
                        records[operation.operation_id] = record
                    if record and record['status'] != 'succeeded':
                        return self._needs_review(plan, 'The prior operation result remains uncertain or failed')
                remaining = [operation for operation in plan.operations if not records[operation.operation_id]]
                tasks = [operation for operation in remaining if operation.kind == 'rerun_task']
                # The full pending set must pass before the first remedial write.
                for operation in remaining:
                    if operation.kind == 'set_variable':
                        self._check_setting(operation)
                    elif operation.kind == 'rerun_task':
                        self._check_task(operation)
                if tasks:
                    self._check_deployment(plan)
                    self.adapter.preview_clear([operation.target for operation in tasks])
                for operation in remaining:
                    self._check_deployment(plan)
                    if operation.kind == 'set_variable':
                        self._check_setting(operation)
                    elif operation.kind == 'rerun_task':
                        self._validate_repair(plan)
                        self._check_task(operation)
                        self.adapter.preview_clear([operation.target])
                    intent = self.worker.begin_operation(plan_id, version, operation.operation_id)
                    if not intent['submit']:
                        record = intent['operation']
                        if record['status'] != 'succeeded':
                            record = self._reconcile(record)
                        if record['status'] != 'succeeded':
                            return self._needs_review(plan, 'The operation result remains uncertain')
                        continue
                    record = intent['operation']
                    try:
                        result = self.adapter.submit_operation(operation)
                    except (httpx.HTTPError, AirflowEvidenceError):
                        self.worker.finish_operation(record['operation_key'], 'unknown', {'reason': 'Airflow submission outcome is unknown', 'target': operation.target.model_dump(mode='json')})
                        reconciled = self._reconcile(record)
                        if reconciled['status'] != 'succeeded':
                            return self._needs_review(plan, 'The Airflow write outcome is unknown')
                    else:
                        self.worker.finish_operation(record['operation_key'], 'succeeded', result)
                    if operation.kind == 'set_variable':
                        self._validate_repair(plan)
                self.worker.queue_job(f'verify:{plan_id}:{version}', plan.incident_id, 'verify', {'plan_id': plan_id, 'version': version})
                return self.worker.update_incident(
                    plan.incident_id,
                    'verifying',
                    reason='Airflow accepted the operations. Recovery is not yet established.',
                    verification_status='pending',
                    verification_plan_id=plan_id,
                    verification_plan_version=version,
                    output_evidence=None,
                )
        except (AirflowEvidenceError, ConflictError, KeyError) as error:
            return self._needs_review(plan, str(error))

    def verify(self, plan_id, version):
        stored = self.worker.get_plan(plan_id, version)
        plan = RecoveryPlan.model_validate(stored['plan'])
        approval = stored.get('approval')
        if (
            not isinstance(approval, dict)
            or approval.get('plan_id') != plan_id
            or approval.get('version') != version
            or approval.get('target') != plan.target.model_dump(mode='json')
        ):
            return self._needs_review(plan, 'The exact stored approval is required for verification.')

        for operation in plan.operations:
            record = self._operation_record(plan, operation)
            if (
                not isinstance(record, dict)
                or record.get('plan_id') != plan_id
                or record.get('version') != version
                or record.get('incident_id') != plan.incident_id
                or record.get('operation') != operation.model_dump(mode='json')
                or record.get('status') != 'succeeded'
                or not isinstance(record.get('result'), dict)
            ):
                return self._needs_review(plan, 'The exact stored operation result is required for verification.')

        selected = [operation for operation in plan.operations if operation.kind == 'rerun_task']
        if not selected:
            return self._needs_review(plan, 'No exact task rerun is present to verify.')
        try:
            snapshots = [self.adapter.snapshot(operation.target) for operation in selected]
            run = self.adapter.run_state(plan.target)
            if any(snapshot.state == 'failed' for snapshot in snapshots):
                return self.worker.update_incident(plan.incident_id, 'escalated', reason='The approved recovery failed. No further automatic clear is permitted.', verification_status='failed', verification_plan_id=plan_id, verification_plan_version=version)
            if any(snapshot.state in {'upstream_failed', 'skipped'} for snapshot in snapshots):
                return self.worker.update_incident(plan.incident_id, 'escalated', reason='The selected recovery task did not complete.', verification_status='failed', verification_plan_id=plan_id, verification_plan_version=version)
            if all(snapshot.state == 'success' for snapshot in snapshots) and run.get('state') == 'success':
                output = self.adapter.output_evidence(snapshots[-1].target)
                value = output.get('output', {})
                zero = isinstance(value, dict) and (any(value.get(key) == 0 for key in ('rows_queried', 'reports_uploaded', 'buckets_written', 'buckets_produced')) or bool(value.get('warning')))
                status = 'escalated' if zero else 'resolved'
                reason = 'Zero output requires an independent source completeness check.' if zero else 'The selected tasks and DAG run succeeded. External dashboard refresh is not verified.'
                return self.worker.update_incident(plan.incident_id, status, reason=reason, verification_status='degraded' if zero else 'task_recovery_observed', verification_plan_id=plan_id, verification_plan_version=version, output_evidence=output)
            return self.worker.update_incident(plan.incident_id, 'verifying', verification_status='pending', verification_plan_id=plan_id, verification_plan_version=version)
        except AirflowEvidenceError as error:
            return self._needs_review(plan, str(error))
