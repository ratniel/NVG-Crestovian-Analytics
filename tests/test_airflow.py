import httpx
import pytest

from app.airflow import AirflowAdapter, AirflowEvidenceError
from app.models import ActionTarget, ResolveRequest


def target(**changes):
    values = dict(airflow_instance='local', dag_id='web_analytics', run_id='run/1', task_id='aggregate_metrics', observed_try_number=4)
    values.update(changes)
    return ActionTarget(**values)


def adapter(handler):
    return AirflowAdapter(client=httpx.Client(base_url='http://airflow/api/v1/', transport=httpx.MockTransport(handler)))


def test_adapter_reads_raw_attempt_and_never_uses_request_credentials():
    seen = []
    def respond(request):
        seen.append(str(request.url))
        return httpx.Response(200, json={'dag_id': 'web_analytics', 'dag_run_id': 'run/1', 'task_id': 'aggregate_metrics', 'map_index': -1, 'try_number': 4, 'max_tries': 3, 'state': 'failed'})
    backend = adapter(respond)
    request = ResolveRequest(dag_id='web_analytics', task_id='aggregate_metrics', target=target(), airflow_url='http://attacker/', airflow_password='secret')
    assert backend.resolve_target(request) == target()
    snapshot = backend.snapshot(target())
    assert snapshot.target.observed_try_number == 4
    assert snapshot.native_retry_pending is False
    assert len(seen) == 2
    assert all(url.startswith('http://airflow/api/v1/') for url in seen)
    assert '%2F' in seen[0]


def test_adapter_rejects_ambiguous_short_target():
    def respond(request):
        if request.url.path.endswith('/dagRuns'):
            return httpx.Response(200, json={'dag_runs': [{'dag_run_id': 'first'}, {'dag_run_id': 'second'}], 'total_entries': 2})
        return httpx.Response(200, json={'dag_id': 'web_analytics', 'dag_run_id': request.url.path.split('/')[-3], 'task_id': 'aggregate_metrics', 'try_number': 4, 'map_index': -1, 'state': 'failed', 'max_tries': 3})
    with pytest.raises(AirflowEvidenceError, match='ambiguous'):
        adapter(respond).resolve_target(ResolveRequest(dag_id='web_analytics', task_id='aggregate_metrics'))


def web_backend(*, duplicate_preview=False, unavailable_definitions=False):
    writes = []
    tasks = [('extract_raw_events', 'success', 1), ('aggregate_metrics', 'failed', 4), ('write_summary', 'upstream_failed', 0)]
    def row(task_id, state, attempt):
        return {'dag_id': 'web_analytics', 'dag_run_id': 'run/1', 'task_id': task_id, 'map_index': -1, 'try_number': attempt, 'max_tries': 3, 'state': state}
    def respond(request):
        path = request.url.path
        if path.endswith('/tasks'):
            if unavailable_definitions:
                return httpx.Response(404)
            definitions = [{'task_id': task_id, 'retries': 3, 'downstream_task_ids': [tasks[index+1][0]] if index < 2 else []} for index, (task_id, _, _) in enumerate(tasks)]
            return httpx.Response(200, json={'tasks': definitions, 'total_entries': 3})
        if path.endswith('/taskInstances'):
            return httpx.Response(200, json={'task_instances': [row(*task) for task in tasks], 'total_entries': 3})
        if '/logs/' in path:
            return httpx.Response(200, json={'content': 'UndefinedColumn: column user_uuid does not exist'})
        if '/variables/' in path:
            return httpx.Response(404)
        if path.endswith('/clearTaskInstances'):
            import json
            body = json.loads(request.content)
            writes.append(body)
            references = [{'dag_id': 'web_analytics', 'dag_run_id': 'run/1', 'task_id': task_id} for task_id in body['task_ids']]
            if duplicate_preview:
                references = [references[0], references[0]]
            return httpx.Response(200, json={'task_instances': references})
        return httpx.Response(200, json=row('aggregate_metrics', 'failed', 4))
    class SchemaBackend(AirflowAdapter):
        def schema_columns(self):
            return {'table': 'public.web_events', 'columns': [{'column_name': 'user_id', 'data_type': 'text'}]}
    return SchemaBackend(client=httpx.Client(base_url='http://airflow/api/v1/', transport=httpx.MockTransport(respond))), writes


def test_plan_creates_missing_variable_and_selects_only_failed_same_run_tasks():
    backend, requests = web_backend()
    plan = backend.prepare_plan(ResolveRequest(dag_id='web_analytics', task_id='aggregate_metrics', target=target()), 'incident')
    assert plan.executable is True
    assert plan.operations[0].setting_exists is False
    assert plan.operations[0].expected_value is None
    assert plan.operations[0].new_value == 'user_id'
    assert [operation.target.task_id for operation in plan.operations[1:]] == ['aggregate_metrics', 'write_summary']
    assert plan.operations[2].target.observed_try_number == 0
    assert requests[0]['task_ids'] == ['aggregate_metrics', 'write_summary']
    assert requests[0]['dry_run'] is True
    assert requests[0]['include_downstream'] is False


@pytest.mark.parametrize('options', [{'duplicate_preview': True}, {'unavailable_definitions': True}])
def test_plan_blocks_incomplete_live_evidence(options):
    backend, _ = web_backend(**options)
    plan = backend.prepare_plan(ResolveRequest(dag_id='web_analytics', task_id='aggregate_metrics', target=target()), 'incident')
    assert plan.executable is False
    assert plan.missing_evidence
    assert plan.operations == []


def test_snapshot_accepts_cleared_null_state_without_claiming_retry_exhaustion():
    def respond(request):
        return httpx.Response(200, json={'dag_id': 'web_analytics', 'dag_run_id': 'run/1', 'task_id': 'aggregate_metrics', 'map_index': -1, 'try_number': 4, 'state': None})
    snapshot = adapter(respond).snapshot(target())
    assert snapshot.state == 'none'
    assert snapshot.native_retry_pending is None


def test_callback_sends_observed_attempt_and_bounds_credentials(monkeypatch):
    import importlib.util
    from pathlib import Path
    from types import SimpleNamespace
    import json
    import urllib.request
    path = Path(__file__).parents[1] / 'airflow/dags/pipeline_callbacks.py'
    spec = importlib.util.spec_from_file_location('pipeline_callbacks', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    captured = []
    class Response:
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False
    def send(request, timeout):
        captured.append(json.loads(request.data))
        return Response()
    monkeypatch.setattr(urllib.request, 'urlopen', send)
    monkeypatch.setenv('AIRFLOW_PASSWORD', 'credentialvalue')
    ti = SimpleNamespace(dag_id='revenue_daily', run_id='run', task_id='validate_checksums', map_index=-1, prev_attempted_tries=4, try_number=5, state='failed', end_date=None)
    module.capture_failure({'ti': ti, 'exception': 'CHECKSUM_MISMATCH: password=credentialvalue', 'danger': 'never send context'})
    assert captured[0]['target']['observed_try_number'] == 4
    assert captured[0]['error_code'] == 'CHECKSUM_MISMATCH'
    assert 'credentialvalue' not in json.dumps(captured)
    assert 'never send context' not in json.dumps(captured)


def test_callback_does_not_use_postgresql_hint_as_error_code(monkeypatch):
    import importlib.util
    from pathlib import Path
    from types import SimpleNamespace
    import json
    import urllib.request
    path = Path(__file__).parents[1] / 'airflow/dags/pipeline_callbacks.py'
    spec = importlib.util.spec_from_file_location('pipeline_callbacks_hint', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    captured = []
    class Response:
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False
    def send(request, timeout):
        captured.append(json.loads(request.data))
        return Response()
    monkeypatch.setattr(urllib.request, 'urlopen', send)
    ti = SimpleNamespace(dag_id='web_analytics', run_id='scheduled-run', task_id='aggregate_metrics', map_index=-1, prev_attempted_tries=1, state='failed', end_date=None)
    exception = 'column "user_uuid" does not exist\nHINT: Perhaps you meant to reference the column "web_events.user_id".'
    module.capture_failure({'ti': ti, 'exception': exception})
    assert captured[0]['error_code'] is None
    assert captured[0]['error_message'] == exception


def test_final_report_callback_captures_zero_output_and_ignores_nonzero(monkeypatch):
    import importlib.util
    from pathlib import Path
    from types import SimpleNamespace
    import json
    import urllib.request
    path = Path(__file__).parents[1] / 'airflow/dags/pipeline_callbacks.py'
    spec = importlib.util.spec_from_file_location('report_callbacks', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    captured = []
    class Response:
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False
    def send(request, timeout):
        captured.append(json.loads(request.data))
        return Response()
    monkeypatch.setattr(urllib.request, 'urlopen', send)
    output = {'reports_uploaded': 0, 'warning': 'zero_uploads'}
    ti = SimpleNamespace(dag_id='report_export', run_id='run', task_id='upload_to_portal', map_index=-1, prev_attempted_tries=1, state='success', end_date=None, xcom_pull=lambda **kwargs: output)
    module.capture_degraded_output({'ti': ti})
    assert captured[0]['status'] == 'degraded'
    assert captured[0]['rows_processed'] == 0
    assert captured[0]['metadata']['source_completeness'] == 'unknown'
    output.update(reports_uploaded=5, warning=None)
    module.capture_degraded_output({'ti': ti})
    assert len(captured) == 1


def test_live_run_deadline_evidence_sets_urgent_policy_before_native_retry():
    from datetime import datetime, timezone
    from app.models import PipelineEvent
    from app.policy import get_policy
    selected = target(dag_id='revenue_daily', task_id='validate_checksums')
    backend = adapter(lambda request: httpx.Response(200, json={'dag_id': 'revenue_daily', 'dag_run_id': 'run/1', 'logical_date': '2026-11-29T03:00:00Z', 'state': 'running'}))
    event = PipelineEvent(event_id='urgent', pipeline_id='pl_revenue_daily', pipeline_type='batch_etl', timestamp='2026-11-29T08:00:00Z', status='failed', target=selected)
    verified = backend.policy_event(event, observed_at=datetime(2026, 11, 29, 8, tzinfo=timezone.utc))
    assert get_policy(verified.pipeline_type).urgent_reason(verified) == 'The revenue SLA breach requires immediate review'
    assert verified.metadata['sla_breached'] is True


@pytest.mark.asyncio
async def test_log_evidence_cursor_moves_backwards_without_skipping_lines():
    backend = adapter(lambda request: httpx.Response(200, json={'content': '\n'.join('line' + str(index) for index in range(10))}))
    first = await backend.inspect('logs', target(), options={'line_count': 3, 'cursor': 0, 'character_limit': 4000})
    segment = first['data']['segments'][0]
    assert segment['lines'] == ['line7', 'line8', 'line9']
    assert segment['next_cursor'] == 3
    second = await backend.inspect('logs', target(), options={'line_count': 3, 'cursor': 3, 'character_limit': 4000})
    assert second['data']['segments'][0]['lines'] == ['line4', 'line5', 'line6']


def test_evidence_filters_short_configured_airflow_password(monkeypatch):
    monkeypatch.setenv('AIRFLOW_PASSWORD', 'short')
    backend = adapter(lambda request: httpx.Response(200, json={'content': 'provider echoed short without a field label'}))
    assert 'short' not in backend.read_logs(target())['content']


def test_snapshot_rejects_failed_attempt_zero_but_downstream_can_be_unstarted():
    backend = adapter(lambda request: httpx.Response(200, json={'dag_id': 'web_analytics', 'dag_run_id': 'run/1', 'task_id': 'aggregate_metrics', 'map_index': -1, 'try_number': 0, 'state': 'failed'}))
    with pytest.raises(AirflowEvidenceError, match='failed attempt'):
        backend.snapshot(target())
    assert target(task_id='write_summary', observed_try_number=0).observed_try_number == 0


def test_plan_preserves_advisory_evidence_and_blocks_reported_evidence_gap():
    from types import SimpleNamespace
    backend, _ = web_backend()
    assessment = SimpleNamespace(action='retry', reasoning='Check the repair first.', evidence_refs=['agent:tool1'], missing_evidence=['The source check is incomplete.'])
    plan = backend.prepare_plan({'dag_id': 'web_analytics', 'task_id': 'aggregate_metrics', 'target': target()}, 'incident', assessment)
    assert plan.executable is False
    assert [operation.kind for operation in plan.operations] == ['set_variable', 'rerun_task', 'rerun_task']
    assert 'agent:tool1' in plan.evidence_refs
    assert plan.missing_evidence == ['The source check is incomplete.']


def test_log_read_stops_oversized_download_at_adapter_boundary():
    downloaded = []
    class OversizedLog(httpx.SyncByteStream):
        def __iter__(self):
            yield b'{"content":"'
            for _ in range(1000):
                downloaded.append(4096)
                yield b'x' * 4096
            yield b'"}'
    backend = adapter(lambda request: httpx.Response(200, stream=OversizedLog()))
    with pytest.raises(AirflowEvidenceError):
        backend.read_logs(target())
    assert sum(downloaded) <= 73728


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["configuration", "schema"])
async def test_web_evidence_cannot_be_read_for_an_unrelated_pipeline(kind):
    reads = []
    backend = adapter(lambda request: reads.append(str(request.url)) or httpx.Response(200, json={}))
    backend.schema_columns = lambda: reads.append("schema") or {}
    result = await backend.inspect(kind, target(dag_id="crm_sync", task_id="extract_from_salesforce"))
    assert result["available"] is False
    assert reads == []
    assert "not permitted" in result["missing_evidence"][0]


def test_task_definitions_do_not_send_unsupported_pagination():
    def respond(request):
        if "limit" in request.url.params:
            return httpx.Response(400, json={"detail": "Extra query parameter limit"})
        return httpx.Response(200, json={"tasks": [{"task_id": "aggregate_metrics", "retries": 3, "downstream_task_ids": []}], "total_entries": 1})
    assert adapter(respond).task_definitions(target())[0]["retries"] == 3


@pytest.mark.asyncio
async def test_airflow_log_chunks_are_requested_as_json_and_keep_real_lines():
    def respond(request):
        if request.headers.get("accept") != "application/json":
            return httpx.Response(200, text="plain text")
        return httpx.Response(200, json={"content": repr([("worker", "line0\nline1\nline2\nline3\nline4")])})
    result = await adapter(respond).inspect("logs", target(), options={"line_count": 3})
    segment = result["data"]["segments"][0]
    assert segment["available"] is True
    assert segment["lines"] == ["line2", "line3", "line4"]
    assert segment["next_cursor"] == 3


def test_task_definitions_accept_integral_airflow_retry_numbers():
    backend = adapter(lambda request: httpx.Response(200, json={"tasks": [{"task_id": "aggregate_metrics", "retries": 3.0, "downstream_task_ids": []}], "total_entries": 1}))
    assert backend.task_definitions(target())[0]["retries"] == 3


@pytest.mark.parametrize("retries", [True, 1.5, -1, "3"])
def test_task_definitions_reject_invalid_retry_counts(retries):
    backend = adapter(lambda request: httpx.Response(200, json={"tasks": [{"task_id": "aggregate_metrics", "retries": retries, "downstream_task_ids": []}], "total_entries": 1}))
    with pytest.raises(AirflowEvidenceError):
        backend.task_definitions(target())


@pytest.mark.asyncio
async def test_model_task_state_excludes_operator_configuration_but_keeps_retry_policy():
    backend = adapter(lambda request: httpx.Response(200, json={}))
    from app.domain.models import TaskSnapshot
    backend.snapshot = lambda selected: TaskSnapshot(target=selected, state="failed", native_retry_pending=False)
    backend.task_instances = lambda selected: [{"target": selected.model_dump(mode="json"), "state": "failed", "max_tries": 3}]
    backend.run_state = lambda selected: {"dag_id": selected.dag_id, "dag_run_id": selected.run_id, "state": "failed", "conf": {"large": "x" * 10000}}
    backend.task_definitions = lambda selected: [{"task_id": selected.task_id, "retries": 3, "retry_delay": {"seconds": 300}, "downstream_task_ids": [], "params": {"large": "x" * 10000}, "ui_color": "blue"}]
    result = await backend.inspect("task_state", target())
    data = result["data"]
    assert "conf" not in data["run"]
    assert "params" not in data["task_definitions"][0]
    assert data["task_definitions"][0]["retries"] == 3
    assert data["task_definitions"][0]["retry_delay"] == {"seconds": 300}
    assert data["snapshot"]["target"]["observed_try_number"] == 4
