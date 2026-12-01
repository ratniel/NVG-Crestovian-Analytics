import json

import httpx
import pytest

from scripts.demo import MODEL_SCENARIOS, SCENARIOS, apply_retry_override, assert_no_conflicting_plan, free_model_settings, investigation_ready, native_retry_policy, new_run_id, phoenix_filter, prepare, require_completed_assessments, require_retry_override, require_run_identity, require_unstarted_task_instance, retry_override_program, stage_failure, trigger_and_follow, verify_phoenix


def test_demo_scenarios_cover_supplied_pipelines():
    assert set(SCENARIOS) == {
        'crm_sync', 'market_feed_legacy', 'risk_scores',
        'revenue_daily', 'web_analytics', 'report_export',
    }


def test_phoenix_filter_uses_incident_id():
    assert phoenix_filter('abc-123') == 'attributes["incident"]["id"] == "abc-123"'


def test_demo_refuses_non_free_model(monkeypatch):
    class Settings:
        base_url = 'https://openrouter.ai/api/v1'
        model = 'paid/model'
        api_key = 'hidden'

    monkeypatch.setattr('app.integrations.model_provider.ModelSettings.from_env', lambda: Settings())
    with pytest.raises(RuntimeError, match='openrouter/free'):
        free_model_settings()


def test_demo_validates_free_model_pricing_without_printing_secrets(monkeypatch):
    class Settings:
        base_url = 'https://openrouter.ai/api/v1'
        model = 'openrouter/free'
        api_key = 'hidden'

        def prices(self):
            return (0, 0, 'free')

    monkeypatch.setattr('app.integrations.model_provider.ModelSettings.from_env', lambda: Settings())
    assert free_model_settings().model == 'openrouter/free'


def test_actual_model_acceptance_covers_six_contract_scenarios():
    assert set(MODEL_SCENARIOS) == {
        'crm_sync', 'market_feed_legacy', 'risk_scores',
        'revenue_daily', 'web_analytics', 'report_export',
    }
    assert set(MODEL_SCENARIOS.values()) == {'D01', 'D06', 'D10', 'D07', 'D14', 'D16'}


def test_live_run_identity_is_fresh_and_checked():
    first = new_run_id()
    second = new_run_id()
    assert first.startswith('manual__codex_demo_')
    assert first != second
    require_run_identity(first, {'dag_run_id': first})
    with pytest.raises(RuntimeError, match='fresh run ID'):
        require_run_identity(first, {'dag_run_id': 'stale_run'})


def test_web_setup_overwrites_repaired_value_only_for_the_demo_variable(monkeypatch):
    class Response:
        status_code = 200

        def raise_for_status(self):
            return None

    class Client:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def patch(self, path, json):
            assert path == 'variables/web_analytics_user_column'
            assert json['value'] == 'user_uuid'
            return Response()

    monkeypatch.setattr('scripts.demo.airflow_client', Client)
    stage_failure('web_analytics')


def test_web_setup_stops_on_airflow_http_failure(monkeypatch):
    class Response:
        status_code = 500

        def raise_for_status(self):
            raise httpx.HTTPStatusError('failed', request=httpx.Request('PATCH', 'http://airflow'), response=httpx.Response(500))

    class Client:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def patch(self, path, json):
            return Response()

    monkeypatch.setattr('scripts.demo.airflow_client', Client)
    with pytest.raises(httpx.HTTPStatusError):
        stage_failure('web_analytics')


def test_prepare_checks_running_services_without_lifecycle_commands(monkeypatch):
    commands = []
    services = ('postgres', 'phoenix', 'airflow-webserver', 'airflow-scheduler', 'triage', 'resolver', 'worker')
    status = '\n'.join(json.dumps({
        'Service': service,
        'State': 'running',
        'Health': '' if service == 'worker' else 'healthy',
    }) for service in services)

    class CommandResult:
        stdout = status

    monkeypatch.setattr('scripts.demo.run', lambda command, **kwargs: commands.append((command, kwargs)) or CommandResult())

    class Response:
        def __init__(self, body=None):
            self.body = body

        def raise_for_status(self):
            return None

        def json(self):
            return self.body

    class Client:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def get(self, url):
            if url.endswith('/health'):
                return Response({'metadatabase': {'status': 'healthy'}})
            return Response()

    monkeypatch.setattr('scripts.demo.httpx.Client', lambda **kwargs: Client())
    prepare()
    assert len(commands) == 1
    assert commands[0][0][-3:] == ['ps', '--format', 'json']
    assert commands[0][1] == {'capture_output': True}


def test_prepare_explains_how_to_start_missing_services(monkeypatch):
    monkeypatch.setattr('scripts.demo.run', lambda command, **kwargs: type('Result', (), {'stdout': ''})())
    class Response:
        def raise_for_status(self):
            return None

        def json(self):
            return {'metadatabase': {'status': 'healthy'}}

    class Client:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def get(self, url):
            return Response()

    monkeypatch.setattr('scripts.demo.httpx.Client', lambda **kwargs: Client())
    with pytest.raises(RuntimeError, match='make run'):
        prepare()


def test_resolved_plan_with_successful_operations_does_not_block_web_demo(monkeypatch):
    operations = [
        {'operation_id': 'set-variable', 'kind': 'set_variable', 'setting_key': 'web_analytics_user_column'},
        {'operation_id': 'rerun-task', 'kind': 'rerun_task'},
    ]
    incident = {
        'status': 'resolved',
        'plans': [{'status': 'executing', 'operations': operations}],
        'operations': [
            {'status': 'succeeded', 'operation': {'operation_id': item['operation_id'], **item}}
            for item in operations
        ],
    }

    class Response:
        def __init__(self, body):
            self.body = body

        def raise_for_status(self):
            return None

        def json(self):
            return self.body

    def get(url, **kwargs):
        if url.endswith('/incidents'):
            return Response([{'incident_id': 'old', 'target': {'dag_id': 'web_analytics'}}])
        return Response(incident)

    monkeypatch.setattr('scripts.demo.httpx.get', get)
    assert_no_conflicting_plan('web_analytics', None, 'web_analytics_user_column')


def test_successful_operations_do_not_clear_an_unresolved_plan_guard(monkeypatch):
    operations = [{'operation_id': 'set-variable', 'kind': 'set_variable', 'setting_key': 'web_analytics_user_column'}]
    incident = {
        'incident_id': 'old',
        'status': 'verifying',
        'plans': [{'plan_id': 'plan-1', 'version': 1, 'status': 'verifying', 'operations': operations}],
        'operations': [{'status': 'succeeded', 'operation': operations[0]}],
    }

    class Response:
        def __init__(self, body):
            self.body = body

        def raise_for_status(self):
            return None

        def json(self):
            return self.body

    def get(url, **kwargs):
        if url.endswith('/incidents'):
            return Response([{'incident_id': 'old', 'target': {'dag_id': 'web_analytics'}}])
        return Response(incident)

    monkeypatch.setattr('scripts.demo.httpx.get', get)
    with pytest.raises(RuntimeError, match='conflicting plan'):
        assert_no_conflicting_plan('web_analytics', None, 'web_analytics_user_column')


def test_pending_web_plan_blocks_failure_injection(monkeypatch):
    incident = {
        'incident_id': 'incident-1',
        'status': 'pending_approval',
        'plans': [{'plan_id': 'plan-1', 'version': 2, 'status': 'pending_approval', 'operations': [{'kind': 'set_variable', 'setting_key': 'web_analytics_user_column'}]}],
        'operations': [],
    }

    class Response:
        def __init__(self, body):
            self.body = body

        def raise_for_status(self):
            return None

        def json(self):
            return self.body

    def get(url, **kwargs):
        if url.endswith('/incidents'):
            return Response([{'incident_id': 'incident-1', 'target': {'dag_id': 'web_analytics', 'run_id': 'run-1'}}])
        return Response(incident)

    monkeypatch.setattr('scripts.demo.httpx.get', get)
    with pytest.raises(RuntimeError, match='incident incident-1, plan plan-1 version 2, run run-1.*pending_approval.*web_analytics_user_column.*human review'):
        assert_no_conflicting_plan('web_analytics', None, 'web_analytics_user_column')


def test_native_retry_policy_reads_airflow_timedelta(monkeypatch):
    class Client:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

    monkeypatch.setattr('scripts.demo.airflow_client', lambda: Client())
    monkeypatch.setattr('scripts.demo.get_json', lambda client, path: {
        'retries': 3.0,
        'retry_delay': {'__type': 'TimeDelta', 'days': 0, 'seconds': 300, 'microseconds': 0},
    })
    assert native_retry_policy('web_analytics') == (3, '5 minutes')


def test_retry_override_accepts_only_supported_retry_counts():
    assert require_retry_override(0, 3) == 0
    assert require_retry_override(1, 3) == 1
    for retries in (-1, 4, True):
        with pytest.raises(ValueError):
            require_retry_override(retries, 3)


def test_retry_override_requires_a_fresh_task_instance():
    class TaskInstance:
        state = 'scheduled'
        _try_number = 0
        max_tries = 3

    assert require_unstarted_task_instance(TaskInstance(), 3) == 3
    with pytest.raises(RuntimeError, match='did not create'):
        require_unstarted_task_instance(None, 3)
    TaskInstance.state = 'running'
    with pytest.raises(RuntimeError, match='already started'):
        require_unstarted_task_instance(TaskInstance(), 3)
    TaskInstance.state = 'scheduled'
    TaskInstance._try_number = 1
    with pytest.raises(RuntimeError, match='already started'):
        require_unstarted_task_instance(TaskInstance(), 3)


def test_retry_override_targets_only_the_fresh_task_instance():
    program = retry_override_program()
    for field in ('dag_id', 'run_id', 'task_id', 'map_index'):
        assert f'TaskInstance.{field} ==' in program
    assert '.with_for_update()' in program
    assert 'task_instance.max_tries = requested_retries' in program
    compile(program, '<airflow_retry_override>', 'exec')


def test_retry_override_command_scopes_the_orm_update_to_one_run(monkeypatch):
    command_result = {
        'dag_id': 'web_analytics',
        'run_id': 'run-1',
        'task_id': 'aggregate_metrics',
        'configured_retries': 3,
        'effective_retries': 0,
    }
    captured = {}

    def run(command, **kwargs):
        captured['command'] = command
        captured['program'] = kwargs['input']
        return type('Result', (), {'returncode': 0, 'stdout': json.dumps(command_result)})()

    monkeypatch.setattr('scripts.demo.subprocess.run', run)
    assert apply_retry_override('web_analytics', 'run-1', 'aggregate_metrics', 0, 3) == command_result
    assert captured['command'][-5:] == ['web_analytics', 'run-1', 'aggregate_metrics', '0', '3']
    assert all(f'TaskInstance.{field} ==' in captured['program'] for field in ('dag_id', 'run_id', 'task_id', 'map_index'))


def test_callback_incident_without_triage_is_not_complete():
    incident = {'incident_id': 'incident-1', 'triage': None, 'resolution': None, 'plans': []}
    assert not investigation_ready(incident)


def test_triage_question_waits_for_resolution_or_plan():
    incident = {'triage': {'investigation_status': 'completed', 'investigation_question': 'Check the setting'}, 'resolution': None, 'plans': []}
    assert not investigation_ready(incident)
    incident['resolution'] = {'investigation_status': 'completed'}
    assert investigation_ready(incident)


def test_web_demo_waits_for_resolution_even_without_triage_question():
    incident = {
        'target': {'dag_id': 'web_analytics'},
        'triage': {'investigation_status': 'completed', 'action': 'escalate'},
        'resolution': None,
        'plans': [],
    }
    assert not investigation_ready(incident)
    incident['resolution'] = {'investigation_status': 'completed'}
    assert investigation_ready(incident)


def test_stopped_assessment_is_complete_but_not_a_pass():
    incident = {'triage': {'investigation_status': 'stopped'}, 'resolution': None, 'plans': []}
    assert investigation_ready(incident)


def test_stopped_resolution_is_not_reported_as_success():
    incident = {
        'triage': {'investigation_status': 'completed'},
        'resolution': {'investigation_status': 'stopped', 'investigation_id': 'resolve-1', 'stop_reason': 'provider timed out'},
    }
    with pytest.raises(RuntimeError, match='resolve-1.*provider timed out'):
        require_completed_assessments(incident)


def test_phoenix_verification_requires_incident_session_and_model_call(monkeypatch):
    incident = {'incident_id': 'incident-1', 'model_calls': [{'call_id': 'call-1'}]}
    row = {'attributes': {'incident.id': 'incident-1', 'session.id': 'incident-1', 'call.id': 'call-1'}}

    class Response:
        def raise_for_status(self):
            return None

        def json(self):
            return {'data': [row]}

    monkeypatch.setattr('scripts.demo.httpx.get', lambda *args, **kwargs: Response())
    assert verify_phoenix(incident) == {'span_count': 1, 'call_ids': ['call-1']}


def test_phoenix_verification_rejects_missing_call_span(monkeypatch):
    incident = {'incident_id': 'incident-1', 'model_calls': [{'call_id': 'call-1'}]}

    class Response:
        def raise_for_status(self):
            return None

        def json(self):
            return {'data': [{'attributes': {'incident.id': 'incident-1', 'session.id': 'incident-1'}}]}

    monkeypatch.setattr('scripts.demo.httpx.get', lambda *args, **kwargs: Response())
    monkeypatch.setattr('scripts.demo.time.monotonic', iter((0, 60)).__next__)
    with pytest.raises(RuntimeError, match='Phoenix is missing model-call spans'):
        verify_phoenix(incident)


def test_phoenix_verification_waits_for_persisted_model_calls(monkeypatch):
    incident = {'incident_id': 'incident-1', 'model_calls': [{'call_id': 'call-1'}]}
    row = {'attributes': {'incident.id': 'incident-1', 'session.id': 'incident-1', 'call.id': 'call-1'}}
    responses = iter(({'data': []}, {'data': [row]}))
    sleeps = []

    class Response:
        def raise_for_status(self):
            return None

        def json(self):
            return next(responses)

    monkeypatch.setattr('scripts.demo.httpx.get', lambda *args, **kwargs: Response())
    monkeypatch.setattr('scripts.demo.time.sleep', lambda duration: sleeps.append(duration))
    assert verify_phoenix(incident) == {'span_count': 1, 'call_ids': ['call-1']}
    assert sleeps == [2]


def test_stopped_agent_reason_is_reported_before_phoenix_failure(monkeypatch, capsys):
    incident = {
        'incident_id': 'incident-1',
        'target': {'dag_id': 'web_analytics', 'task_id': 'aggregate_metrics', 'run_id': 'run-1'},
        'triage': {'investigation_status': 'stopped', 'investigation_id': 'investigation-1', 'assessment_id': 'assessment-1', 'stop_reason': 'Provider returned HTTP 429.'},
        'resolution': None,
        'plans': [],
    }

    class Response:
        def __init__(self, body):
            self.body = body

        def raise_for_status(self):
            return None

        def json(self):
            return self.body

    class Client:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def post(self, path, json):
            return Response({'dag_run_id': json['dag_run_id']})

        def get(self, path):
            return Response({'task_instances': [{'task_id': 'aggregate_metrics', 'state': 'failed', 'try_number': 1}]})

    def get(url, **kwargs):
        if url.endswith('/incidents'):
            return Response([{'incident_id': 'incident-1', 'target': incident['target']}])
        return Response(incident)

    monkeypatch.setattr('scripts.demo.airflow_client', Client)
    monkeypatch.setattr('scripts.demo.new_run_id', lambda: 'run-1')
    monkeypatch.setattr('scripts.demo.get_json', lambda *args: {'state': 'failed'})
    monkeypatch.setattr('scripts.demo.httpx.get', get)
    monkeypatch.setattr('scripts.demo.time.sleep', lambda _: None)
    monkeypatch.setattr('scripts.demo.verify_phoenix', lambda _: pytest.fail('Phoenix ran before the agent stop check'))

    with pytest.raises(RuntimeError, match='investigation-1 stopped: Provider returned HTTP 429'):
        trigger_and_follow('web_analytics', 1)
    assert 'Provider returned HTTP 429' in capsys.readouterr().out
