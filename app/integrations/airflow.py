"""Bounded Airflow reads and explicitly approved operation requests."""
import ast
import hashlib
import json
import os
from datetime import datetime, timedelta, timezone
from urllib.parse import quote
from uuid import uuid4

import httpx
import psycopg
from psycopg.rows import dict_row

from app.domain.models import ActionTarget, PlanOperation, RecoveryPlan, RecoveryPreconditions, ResolveRequest, TaskSnapshot
from app.domain.policy import get_policy
from app.observability.redaction import redact


class AirflowEvidenceError(ValueError):
    pass


def now_utc():
    return datetime.now(timezone.utc)


def component(value):
    return quote(str(value), safe='')


def definition_fingerprint(definitions):
    fields = ('task_id', 'retries', 'retry_delay', 'retry_exponential_backoff', 'max_retry_delay', 'trigger_rule')
    selected = []
    for row in definitions:
        entry = {key: row.get(key) for key in fields}
        entry['downstream_task_ids'] = sorted(row['downstream_task_ids'])
        selected.append(entry)
    selected.sort(key=lambda row: row['task_id'])
    return hashlib.sha256(json.dumps(selected, sort_keys=True).encode()).hexdigest()


class AirflowAdapter:
    def __init__(self, client=None, instance=None, schema_database_url=None):
        self.instance = instance or os.getenv('AIRFLOW_INSTANCE', 'local')
        self._credential_values = {os.getenv('AIRFLOW_PASSWORD', 'admin')}
        self.client = client or httpx.Client(
            base_url=os.getenv('AIRFLOW_URL', 'http://localhost:8080').rstrip('/') + '/api/v1/',
            auth=(os.getenv('AIRFLOW_USER', 'admin'), os.getenv('AIRFLOW_PASSWORD', 'admin')),
            timeout=10, follow_redirects=False,
        )
        self.schema_database_url = schema_database_url or os.getenv('SCHEMA_DATABASE_URL')

    def _safe_document(self, value):
        if isinstance(value, dict):
            return {key: self._safe_document(item) for key, item in value.items()}
        if isinstance(value, list):
            return [self._safe_document(item) for item in value]
        if isinstance(value, str):
            if len(value) > 16000:
                raise AirflowEvidenceError('An evidence field exceeds the permitted size')
            value = redact(value)
            for secret in self._credential_values:
                if secret:
                    value = value.replace(secret, '[REDACTED]')
        return value

    def _read(self, path, params=None, absent=False, byte_limit=262144, sanitize=True):
        try:
            with self.client.stream('GET', path, params=params, headers={'Accept': 'application/json'}) as response:
                if absent and response.status_code == 404:
                    return None
                response.raise_for_status()
                content = bytearray()
                for chunk in response.iter_bytes(chunk_size=8192):
                    if len(content) + len(chunk) > byte_limit:
                        raise AirflowEvidenceError('The evidence download exceeds the permitted size')
                    content.extend(chunk)
                document = json.loads(content)
            if not isinstance(document, dict):
                raise ValueError('Expected an object')
            if sanitize:
                return redact(self._safe_document(document))
            return document
        except (httpx.HTTPError, ValueError):
            raise AirflowEvidenceError('Airflow evidence is unavailable or invalid') from None

    def _collection(self, path, key, params=None, *, paginated=True):
        parameters = {'limit': 100, **(params or {})} if paginated else params
        document = self._read(path, parameters)
        rows = document.get(key)
        total = document.get('total_entries')
        if not isinstance(rows, list) or len(rows) > 100 or type(total) is not int or total != len(rows):
            raise AirflowEvidenceError('The bounded Airflow collection is incomplete')
        if any(not isinstance(row, dict) for row in rows):
            raise AirflowEvidenceError('Invalid Airflow collection')
        return rows

    def _check_target(self, target):
        if target.airflow_instance != self.instance:
            raise AirflowEvidenceError('Unknown Airflow instance')

    def _run_path(self, target):
        self._check_target(target)
        return f'dags/{component(target.dag_id)}/dagRuns/{component(target.run_id)}'

    def _task_path(self, target):
        path = self._run_path(target) + '/taskInstances/' + component(target.task_id)
        if target.map_index >= 0:
            path += '/' + str(target.map_index)
        return path

    def _target_from_row(self, target, row):
        if row.get('dag_id') != target.dag_id or row.get('dag_run_id') != target.run_id or not isinstance(row.get('task_id'), str):
            raise AirflowEvidenceError('The task identity does not match')
        attempt = row.get('try_number')
        index = row.get('map_index', -1)
        if type(attempt) is not int or attempt < 0 or type(index) is not int:
            raise AirflowEvidenceError('Invalid task attempt or mapped index')
        return target.model_copy(update={'task_id': row['task_id'], 'map_index': index, 'observed_try_number': attempt})

    def snapshot(self, target):
        row = self._read(self._task_path(target))
        live = self._target_from_row(target, row)
        if live.task_key() != target.task_key() or ('state' not in row) or (row['state'] is not None and not isinstance(row['state'], str)):
            raise AirflowEvidenceError('The task snapshot does not match')
        state = row['state'] or 'none'
        if state == 'failed' and live.observed_try_number < 1:
            raise AirflowEvidenceError('A failed attempt must be at least 1')
        pending = True if state == 'up_for_retry' else False if state in {'failed', 'success', 'upstream_failed', 'skipped'} else None
        return TaskSnapshot(target=live, state=state, native_retry_pending=pending, observed_at=now_utc())

    def resolve_target(self, request):
        request = ResolveRequest.model_validate(request)
        if request.target:
            if (request.dag_id, request.task_id) != (request.target.dag_id, request.target.task_id):
                raise AirflowEvidenceError('The request target does not match')
            snapshot = self.snapshot(request.target)
            if snapshot.target != request.target:
                raise AirflowEvidenceError('The observed task attempt changed')
            return request.target
        runs = self._collection(f'dags/{component(request.dag_id)}/dagRuns', 'dag_runs', {'state': 'failed'})
        matches = []
        for run in runs:
            candidate = ActionTarget(airflow_instance=self.instance, dag_id=request.dag_id, run_id=run['dag_run_id'], task_id=request.task_id, observed_try_number=0)
            snapshot = self.snapshot(candidate)
            if snapshot.state == 'failed':
                matches.append(snapshot.target)
        if len(matches) != 1:
            raise AirflowEvidenceError('The short target is absent or ambiguous')
        return matches[0]

    def task_instances(self, target):
        rows = self._collection(self._run_path(target) + '/taskInstances', 'task_instances')
        result = []
        keys = set()
        for row in rows:
            observed = self._target_from_row(target, row)
            if observed.task_key() in keys:
                raise AirflowEvidenceError('Duplicate task instances')
            keys.add(observed.task_key())
            result.append({'target': observed.model_dump(mode='json'), 'state': row.get('state'), 'max_tries': row.get('max_tries')})
        return result

    def task_definitions(self, target):
        self._check_target(target)
        rows = self._collection(f'dags/{component(target.dag_id)}/tasks', 'tasks', paginated=False)
        for row in rows:
            retries = row.get('retries')
            if type(retries) is float and retries.is_integer():
                row['retries'] = int(retries)
            if not isinstance(row.get('task_id'), str) or type(row.get('retries')) is not int or row['retries'] < 0 or not isinstance(row.get('downstream_task_ids'), list) or any(not isinstance(value, str) for value in row['downstream_task_ids']):
                raise AirflowEvidenceError('Live task definitions are incomplete')
        if len({row['task_id'] for row in rows}) != len(rows):
            raise AirflowEvidenceError('Duplicate task definitions')
        return rows

    def read_logs(self, target):
        if target.observed_try_number < 1:
            raise AirflowEvidenceError('An unstarted task has no attempt log')
        params = {'full_content': 'true'}
        if target.map_index >= 0:
            params['map_index'] = target.map_index
        document = self._read(self._run_path(target) + f'/taskInstances/{component(target.task_id)}/logs/{target.observed_try_number}', params, byte_limit=65536, sanitize=False)
        content = document.get('content')
        if not isinstance(content, str):
            raise AirflowEvidenceError('The task log is invalid')
        # Airflow 2 returns local log chunks as a Python literal inside JSON.
        if content.startswith('[('):
            try:
                chunks = ast.literal_eval(content)
            except (ValueError, SyntaxError, MemoryError, RecursionError):
                raise AirflowEvidenceError('The task log chunks are invalid') from None
            if not isinstance(chunks, list) or any(not isinstance(chunk, tuple) or len(chunk) != 2 or not isinstance(chunk[1], str) for chunk in chunks):
                raise AirflowEvidenceError('The task log chunks are invalid')
            content = '\n'.join(chunk[1] for chunk in chunks)
        return {'content': self._safe_document(content[-16000:]), 'truncated': len(content) > 16000, 'attempt': target.observed_try_number}

    def run_history(self, target):
        self._check_target(target)
        return self._collection(f'dags/{component(target.dag_id)}/dagRuns', 'dag_runs')

    def run_state(self, target):
        row = self._read(self._run_path(target))
        if row.get('dag_id') != target.dag_id or row.get('dag_run_id') != target.run_id:
            raise AirflowEvidenceError('The run identity does not match')
        return row

    def variable(self, key='web_analytics_user_column'):
        if key != 'web_analytics_user_column':
            raise AirflowEvidenceError('The setting is not permitted')
        row = self._read('variables/' + component(key), absent=True)
        if row is None:
            return {'key': key, 'exists': False, 'value': None, 'effective_value': 'user_uuid'}
        if row.get('key') != key or not isinstance(row.get('value'), str):
            raise AirflowEvidenceError('The setting value is invalid')
        return {'key': key, 'exists': True, 'value': row['value'], 'effective_value': row['value']}

    def schema_columns(self):
        if not self.schema_database_url:
            raise AirflowEvidenceError('The trusted schema reader is not configured')
        try:
            with psycopg.connect(self.schema_database_url, row_factory=dict_row, connect_timeout=3, autocommit=True) as connection:
                connection.execute('BEGIN READ ONLY')
                connection.execute("SET LOCAL statement_timeout = '2000ms'")
                rows = connection.execute('SELECT column_name, data_type FROM information_schema.columns WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position', ('public', 'web_events')).fetchall()
        except psycopg.Error:
            raise AirflowEvidenceError('The approved table schema is unavailable') from None
        if not rows:
            raise AirflowEvidenceError('The approved table schema is empty or unavailable')
        return {'table': 'public.web_events', 'columns': rows}

    def output_evidence(self, target):
        row = self._read(self._task_path(target) + '/xcomEntries/return_value', absent=True)
        if row is None:
            return {'available': False, 'source_completeness': 'unknown'}
        value = row.get('value')
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError:
                value = {'unparsed': value[:2000]}
        return {'available': True, 'output': value, 'source_completeness': 'unknown', 'dashboard_refresh': 'not_verified'}

    def preview_clear(self, targets):
        if not targets or any(target.map_index != -1 for target in targets):
            raise AirflowEvidenceError('Exact mapped clear requires manual handling')
        root = targets[0]
        if any((target.airflow_instance, target.dag_id, target.run_id) != (root.airflow_instance, root.dag_id, root.run_id) for target in targets):
            raise AirflowEvidenceError('The clear task set crosses run boundaries')
        body = self._clear_body(targets, True)
        try:
            response = self.client.post(f'dags/{component(root.dag_id)}/clearTaskInstances', json=body)
            response.raise_for_status()
            rows = response.json()['task_instances']
            expected = {(target.dag_id, target.run_id, target.task_id) for target in targets}
            actual = [(row['dag_id'], row['dag_run_id'], row['task_id']) for row in rows]
            if len(actual) != len(expected) or set(actual) != expected:
                raise ValueError('Mismatched clear preview')
        except (httpx.HTTPError, KeyError, TypeError, ValueError):
            raise AirflowEvidenceError('The clear preview does not prove the exact selected task set') from None
        return body

    def _clear_body(self, targets, dry_run):
        return {'dag_run_id': targets[0].run_id, 'task_ids': [target.task_id for target in targets], 'dry_run': dry_run, 'only_failed': True, 'only_running': False, 'include_subdags': False, 'include_parentdag': False, 'include_upstream': False, 'include_downstream': False, 'include_future': False, 'include_past': False, 'reset_dag_runs': True}

    def submit_operation(self, operation):
        # RecoveryExecutor is the sole caller after durable approval and intent.
        if operation.kind == 'set_variable':
            body = {'key': operation.setting_key, 'value': operation.new_value}
            if operation.setting_exists:
                response = self.client.patch('variables/' + component(operation.setting_key), json=body)
            else:
                response = self.client.post('variables', json=body)
        elif operation.kind == 'rerun_task':
            response = self.client.post(f'dags/{component(operation.target.dag_id)}/clearTaskInstances', json=self._clear_body([operation.target], False))
        else:
            raise AirflowEvidenceError('The operation cannot execute')
        response.raise_for_status()
        return {'accepted': True, 'http_status': response.status_code, 'target': operation.target.model_dump(mode='json')}

    def log_segments(self, target, options=None):
        options = options or {}
        if set(options) - {'task_ids', 'try_numbers', 'line_count', 'cursor', 'character_limit'}:
            raise AirflowEvidenceError('Unknown log options')
        task_ids = options.get('task_ids') or [target.task_id]
        attempts = options.get('try_numbers') or [target.observed_try_number]
        line_count = options.get('line_count', 5)
        cursor = options.get('cursor', 0)
        character_limit = options.get('character_limit', 4000)
        if not isinstance(task_ids, list) or not 1 <= len(task_ids) <= 3 or any(not isinstance(value, str) or not value or len(value) > 250 for value in task_ids):
            raise AirflowEvidenceError('Invalid log task selection')
        if not isinstance(attempts, list) or not 1 <= len(attempts) <= 3 or any(type(value) is not int or value < 1 or value > target.observed_try_number for value in attempts):
            raise AirflowEvidenceError('Invalid log attempt selection')
        if line_count not in {3, 5, 7} or type(cursor) is not int or cursor < 0 or type(character_limit) is not int or not 500 <= character_limit <= 4000:
            raise AirflowEvidenceError('Invalid bounded log options')
        result = {'segments': []}
        requests = [(task_id, attempt) for task_id in task_ids for attempt in attempts]
        for position, (task_id, attempt) in enumerate(requests):
            selected = target.model_copy(update={'task_id': task_id, 'observed_try_number': attempt})
            segment = {'task_id': task_id, 'try_number': attempt, 'cursor': cursor, 'next_cursor': None}
            try:
                log = self.read_logs(selected)
                lines = log['content'].splitlines()
                end = max(0, len(lines) - cursor)
                start = max(0, end - line_count)
                segment.update(lines=lines[start:end], next_cursor=cursor + (end - start) if start > 0 else None, source_truncated=log['truncated'], available=True)
            except AirflowEvidenceError:
                segment.update(available=False, missing_evidence=['The selected attempt log is unavailable'])
            proposed = {'segments': result['segments'] + [segment]}
            if len(json.dumps(proposed)) > character_limit - 400:
                result['budget_exhausted'] = True
                result['omitted_segments'] = len(requests) - position
                # No cursor advances for a segment that was not returned.
                break
            result['segments'].append(segment)
        return result

    def model_task_state(self, target):
        """Keep execution facts while excluding operator and run configuration."""
        snapshot = self.snapshot(target).model_dump(mode='json')
        instances = self.task_instances(target)
        run = self.run_state(target)
        definitions = self.task_definitions(target)
        task_fields = {'task_id', 'retries', 'retry_delay', 'retry_exponential_backoff', 'max_retry_delay', 'trigger_rule', 'downstream_task_ids', 'execution_timeout', 'is_mapped', 'operator_name'}
        run_fields = {'dag_id', 'dag_run_id', 'state', 'logical_date', 'execution_date', 'data_interval_start', 'data_interval_end', 'start_date', 'end_date', 'run_type'}
        omitted_task_fields = set()
        tasks = []
        for definition in definitions:
            omitted_task_fields.update(set(definition) - task_fields)
            tasks.append({key: value for key, value in definition.items() if key in task_fields})
        return {
            'snapshot': snapshot,
            'task_instances': instances,
            'run': {key: value for key, value in run.items() if key in run_fields},
            'task_definitions': tasks,
            'omitted_fields': {'task_definitions': sorted(omitted_task_fields), 'run': sorted(set(run) - run_fields)},
        }

    async def inspect(self, kind, target, *, as_of=None, options=None):
        import asyncio
        readers = {'logs': lambda: self.log_segments(target, options), 'task_state': lambda: self.model_task_state(target), 'configuration': self.variable, 'schema': self.schema_columns}
        if kind not in readers:
            raise AirflowEvidenceError('Unknown evidence kind')
        try:
            self._check_target(target)
            if kind in {'configuration', 'schema'} and target.dag_id != 'web_analytics':
                raise AirflowEvidenceError('Web analytics evidence is not permitted for this pipeline')
            data = await asyncio.to_thread(readers[kind])
            return {'source': 'airflow:' + kind, 'observed_at': now_utc().isoformat(), 'data': data, 'available': True}
        except AirflowEvidenceError as error:
            return {'source': 'airflow:' + kind, 'observed_at': now_utc().isoformat(), 'data': {}, 'available': False, 'missing_evidence': [str(error)]}

    def policy_event(self, event, observed_at=None):
        target = event.target
        if target is None or target.dag_id not in {'revenue_daily', 'risk_scores'}:
            return event
        run = self.run_state(target)
        date_value = run.get('data_interval_end') or run.get('logical_date') or run.get('execution_date')
        try:
            scheduled = datetime.fromisoformat(date_value.replace('Z', '+00:00'))
            if scheduled.tzinfo is None:
                raise ValueError('Missing timezone')
        except (AttributeError, TypeError, ValueError):
            raise AirflowEvidenceError('The live run deadline is unavailable') from None
        scheduled = scheduled.astimezone(timezone.utc)
        current = observed_at or now_utc()
        deadline = scheduled.replace(hour=7, minute=0, second=0, microsecond=0)
        metadata = dict(event.metadata or {})
        metadata['deadline_evidence'] = {'source': 'airflow:dag_run', 'deadline': deadline.isoformat(), 'observed_at': current.isoformat()}
        if target.dag_id == 'revenue_daily':
            metadata['sla_breached'] = current >= deadline
        else:
            logs = self.read_logs(target)['content'].lower()
            persistent_outage = 'upstream_unavailable' in logs and 'persisted' in logs
            metadata['cannot_meet_market_gate'] = persistent_outage and current + timedelta(seconds=180) >= deadline
        return event.model_copy(update={'metadata': metadata})

    def prepare_plan(self, request, incident_id, assessment=None, attempt_history=None):
        request = ResolveRequest.model_validate(request)
        target = request.target or self.resolve_target(request)
        reason = getattr(assessment, 'reasoning', None) or 'The incident requires a live recovery check.'
        plan = RecoveryPlan(plan_id=str(uuid4()), incident_id=incident_id, target=target, pipeline_type=request.pipeline_type, reasoning=reason, attempt_history=attempt_history or request.attempt_history)
        plan.evidence_refs = list(getattr(assessment, 'evidence_refs', []) or [])
        plan.missing_evidence = list(getattr(assessment, 'missing_evidence', []) or [])
        if assessment is not None and assessment.action in {'skip', 'escalate'}:
            plan.action = assessment.action
            plan.proposed_action = assessment.action
            plan.status = 'assessed'
            return plan
        policy = get_policy(request.pipeline_type)
        if policy is None:
            plan.missing_evidence = ['Unknown pipeline type']
            return plan
        try:
            if target.map_index != -1:
                raise AirflowEvidenceError('Mapped tasks require manual handling')
            if target.dag_id != 'web_analytics' or target.task_id != 'aggregate_metrics':
                raise AirflowEvidenceError('No independently verified repair is available for this task')
            definitions = self.task_definitions(target)
            expected_edges = {'extract_raw_events': ['aggregate_metrics'], 'aggregate_metrics': ['write_summary'], 'write_summary': []}
            if {row['task_id']: sorted(row['downstream_task_ids']) for row in definitions} != expected_edges:
                raise AirflowEvidenceError('The deployed dependency set changed')
            instances = self.task_instances(target)
            by_id = {row['target']['task_id']: row for row in instances}
            if len(by_id) != 3 or any(row['target']['map_index'] != -1 for row in instances):
                raise AirflowEvidenceError('The current task set is incomplete or mapped')
            if by_id['extract_raw_events']['state'] != 'success':
                raise AirflowEvidenceError('Successful extraction is not established')
            selected = []
            for task_id in ('aggregate_metrics', 'write_summary'):
                row = by_id[task_id]
                if row['state'] not in {'failed', 'upstream_failed'}:
                    raise AirflowEvidenceError('The selected task state changed')
                selected.append(ActionTarget.model_validate(row['target']))
            if selected[0] != target:
                raise AirflowEvidenceError('The failed attempt changed')
            logs = self.read_logs(target)['content'].lower()
            if not any(marker in logs for marker in ('user_uuid', 'undefinedcolumn', 'columnnotfound', 'does not exist')):
                raise AirflowEvidenceError('The configuration failure is not established')
            setting = self.variable()
            columns = self.schema_columns()['columns']
            if 'user_id' not in {row['column_name'] for row in columns} or setting['effective_value'] == 'user_id':
                raise AirflowEvidenceError('The proposed schema repair is not established')
            self.preview_clear(selected)
            plan.operations = [PlanOperation(operation_id='repair_user_column', kind='set_variable', target=target, setting_key=setting['key'], setting_exists=setting['exists'], expected_value=setting['value'], new_value='user_id', description='Create the missing Variable with user_id.' if not setting['exists'] else 'Set the approved Variable to user_id.')]
            for selected_target in selected:
                plan.operations.append(PlanOperation(operation_id='rerun_' + selected_target.task_id, kind='rerun_task', target=selected_target, expected_state=by_id[selected_target.task_id]['state'], description='Clear this exact failed task in the selected run.'))
            preserved = by_id['extract_raw_events']
            plan.preconditions = RecoveryPreconditions(task_definitions=definitions, preserved_tasks=[TaskSnapshot(target=ActionTarget.model_validate(preserved['target']), state='success')])
            plan.recovery_basis = 'verified_repair'
            plan.executable = not plan.missing_evidence and (assessment is None or getattr(assessment, 'action', None) == 'retry')
            plan.evidence_refs.extend(['airflow:task_state', 'airflow:configuration', 'airflow:schema', 'airflow:logs', 'airflow:clear_preview'])
        except (AirflowEvidenceError, KeyError) as error:
            plan.missing_evidence = list(dict.fromkeys(plan.missing_evidence + [str(error)]))
        return plan
