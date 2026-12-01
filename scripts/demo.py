"""Prepare local demo services or follow one live Airflow run."""
import argparse
import json
import os
import subprocess
import sys
import time
from uuid import uuid4

import httpx

from app.config import Settings


SCENARIOS = {
    'crm_sync': ('extract_from_salesforce', 'transient', 2),
    'market_feed_legacy': ('ingest_bloomberg_feed', 'retired', 0),
    'risk_scores': ('fetch_account_positions', 'persistent', 0),
    'revenue_daily': ('validate_checksums', 'data_corruption', 0),
    'web_analytics': ('aggregate_metrics', 'configuration', 0),
    'report_export': ('upload_to_portal', 'zero_rows', 0),
}
MODEL_SCENARIOS = {
    'crm_sync': 'D01',
    'market_feed_legacy': 'D06',
    'risk_scores': 'D10',
    'revenue_daily': 'D07',
    'web_analytics': 'D14',
    'report_export': 'D16',
}

COMPOSE = ['docker', 'compose', '--env-file', '.env', '-f', 'airflow/docker-compose.yml']
APP_URL = 'http://127.0.0.1:8000'
AIRFLOW_URL = os.getenv('AIRFLOW_URL', 'http://127.0.0.1:8080').rstrip('/')
PHOENIX_URL = 'http://127.0.0.1:6006'


def new_run_id():
    return 'manual__codex_demo_' + uuid4().hex


def require_run_identity(requested, document):
    if not isinstance(document, dict) or document.get('dag_run_id') != requested:
        raise RuntimeError('Airflow did not accept the requested fresh run ID')


def investigation_ready(incident):
    triage = incident.get('triage')
    if not isinstance(triage, dict) or triage.get('investigation_status') not in {'completed', 'stopped'}:
        return False
    if triage.get('investigation_status') == 'stopped' or triage.get('action') == 'skip':
        return True
    target = incident.get('target') or {}
    needs_resolution = bool(triage.get('investigation_question')) or target.get('dag_id') == 'web_analytics' and triage.get('action') != 'skip'
    if needs_resolution:
        resolution = incident.get('resolution')
        return bool(incident.get('plans')) or isinstance(resolution, dict) and resolution.get('investigation_status') in {'completed', 'stopped'}
    return True


def require_completed_assessments(incident):
    for agent in ('triage', 'resolution'):
        assessment = incident.get(agent)
        if isinstance(assessment, dict) and assessment.get('investigation_status') == 'stopped':
            investigation_id = assessment.get('investigation_id') or 'unknown'
            reason = assessment.get('stop_reason') or 'no stop reason was stored'
            raise RuntimeError(f'{agent} investigation {investigation_id} stopped: {reason}')


def free_model_settings():
    from app.integrations.model_provider import ModelSettings, OPENROUTER_ENDPOINT

    settings = ModelSettings.from_env()
    if settings.base_url.rstrip('/') != OPENROUTER_ENDPOINT or settings.model != 'openrouter/free':
        raise RuntimeError('Demo model calls require the configured openrouter/free model')
    if not settings.api_key:
        raise RuntimeError('Demo model calls require LLM_API_KEY')
    settings.prices()
    return settings


def phoenix_filter(incident_id):
    if not incident_id or any(char in incident_id for char in '"\\\n\r'):
        raise ValueError('Invalid incident ID')
    return f'attributes["incident"]["id"] == "{incident_id}"'


def phoenix_span_count(incident_id):
    response = httpx.get(
        f'{PHOENIX_URL}/v1/projects/pipeline-triage/spans',
        params={'limit': 100, 'attribute': f'incident.id:{incident_id}'},
        timeout=10,
        follow_redirects=False,
    )
    response.raise_for_status()
    document = response.json()
    rows = document.get('data') if isinstance(document, dict) else None
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise RuntimeError(f'Phoenix returned invalid spans for incident {incident_id}')
    return sum(
        row.get('attributes', {}).get('incident.id') == incident_id
        and row.get('attributes', {}).get('session.id') == incident_id
        for row in rows
    )


def verify_phoenix(incident):
    incident_id = incident['incident_id']
    response = httpx.get(f'{PHOENIX_URL}/v1/projects/pipeline-triage/spans', params={'limit': 100, 'attribute': f'incident.id:{incident_id}'}, timeout=10, follow_redirects=False)
    response.raise_for_status()
    document = response.json()
    rows = document.get('data') if isinstance(document, dict) else None
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise RuntimeError(f'Phoenix returned invalid spans for incident {incident_id}')
    spans = [row for row in rows if row.get('attributes', {}).get('incident.id') == incident_id and row.get('attributes', {}).get('session.id') == incident_id]
    call_ids = {item.get('call_id') for item in incident.get('model_calls', []) if item.get('call_id')}
    span_call_ids = {row.get('attributes', {}).get('call.id') for row in spans}
    if not spans or not call_ids.issubset(span_call_ids):
        raise RuntimeError(f'Phoenix is missing model-call spans for incident {incident_id}')
    return {'span_count': len(spans), 'call_ids': sorted(call_ids)}


def run(command):
    try:
        return subprocess.run(command, check=True, text=True)
    except (OSError, subprocess.CalledProcessError) as error:
        raise RuntimeError(f'Command failed: {command[0]}') from error


def airflow_client():
    return httpx.Client(
        base_url=AIRFLOW_URL + '/api/v1/',
        auth=(os.getenv('AIRFLOW_USER', 'admin'), os.getenv('AIRFLOW_PASSWORD', 'admin')),
        timeout=10,
        follow_redirects=False,
    )


def get_json(client, path):
    response = client.get(path)
    response.raise_for_status()
    value = response.json()
    if not isinstance(value, dict):
        raise RuntimeError('Airflow returned an invalid response')
    return value


def native_retry_policy(dag_id):
    task_id = SCENARIOS[dag_id][0]
    with airflow_client() as client:
        definition = get_json(client, f'dags/{dag_id}/tasks/{task_id}')
    retries = definition.get('retries')
    retry_delay = definition.get('retry_delay')
    if type(retries) is float and retries.is_integer():
        retries = int(retries)
    if type(retries) is not int or retries < 0 or not isinstance(retry_delay, dict) or retry_delay.get('__type') != 'TimeDelta':
        raise RuntimeError('Airflow did not return the selected task retry policy')
    parts = [retry_delay.get(key, 0) for key in ('days', 'seconds', 'microseconds')]
    if any(type(value) is not int or value < 0 for value in parts):
        raise RuntimeError('Airflow returned an invalid task retry delay')
    total_seconds = parts[0] * 86400 + parts[1] + parts[2] / 1_000_000
    delay = f'{total_seconds:g} seconds'
    if total_seconds and total_seconds % 60 == 0:
        delay = f'{total_seconds / 60:g} minutes'
    return retries, delay


def prepare():
    Settings.from_env()
    free_model_settings()
    run(COMPOSE + ['config', '--quiet'])
    run(COMPOSE + ['up', '-d', '--wait', 'postgres', 'phoenix', 'airflow-webserver', 'airflow-scheduler', 'triage', 'resolver', 'worker'])
    with httpx.Client(timeout=10, follow_redirects=False) as client:
        app = client.get(APP_URL + '/ready')
        app.raise_for_status()
        airflow = client.get(AIRFLOW_URL + '/health')
        airflow.raise_for_status()
        health = airflow.json()
        metadatabase = health.get('metadatabase') if isinstance(health, dict) else None
        if not isinstance(metadatabase, dict) or metadatabase.get('status') != 'healthy':
            raise RuntimeError('Airflow metadatabase is not healthy')
    print('Demo services are ready. No scenario state or history was changed.')


def model_acceptance():
    from app.storage.database import Store
    from app.worker import Worker
    from scripts.evaluate import ROOT, evaluate_case

    settings = free_model_settings()
    store = Store(os.environ['DATABASE_URL'], os.getenv('DATABASE_SCHEMA', 'pipeline_app'))
    store.initialize()
    worker = Worker(store)
    cases = json.loads((ROOT / 'evals/cases.json').read_text())
    selected = {case['id']: case for case in cases}
    results = []
    for dag_id, case_id in MODEL_SCENARIOS.items():
        result = evaluate_case(selected[case_id], worker, model=True, settings=settings)
        if result.get('status') == 'provider_unavailable' or not result.get('calls') or result.get('assessment_status') == 'stopped':
            acceptance_status = 'blocked'
        elif result.get('model_assessment_action') != result.get('expected_action') or result.get('effective_policy_action') != result.get('expected_action'):
            acceptance_status = 'failed'
        else:
            acceptance_status = 'passed'
        action = result.get('effective_policy_action')
        if action == 'skip':
            resolution = 'no action; the triage result skips remediation'
        elif dag_id == 'web_analytics':
            resolution = 'manual review; this controlled target cannot produce a live repair plan'
        elif action == 'escalate':
            resolution = 'manual review; no supported automatic repair was prepared'
        else:
            resolution = 'not run; no remedial write is allowed in controlled evidence acceptance'
        result.update(
            scenario=dag_id,
            acceptance_status=acceptance_status,
            evidence_source='controlled sample evidence; not an Airflow callback',
            resolution=resolution,
            phoenix_correlation='not available',
            phoenix_filter=phoenix_filter(result.get('incident_id', '')) if result.get('incident_id') else None,
        )
        if result.get('incident_id'):
            try:
                result['phoenix_correlation'] = f'{phoenix_span_count(result["incident_id"])} spans'
            except (httpx.HTTPError, RuntimeError, ValueError):
                result['phoenix_correlation'] = 'unavailable'
        results.append(result)
        print(json.dumps(result, sort_keys=True))
    return 0 if all(result['acceptance_status'] == 'passed' for result in results) else 1


def assert_no_conflicting_plan(dag_id, run_id, setting_key=None):
    # shortcut: this local demo scans 500 incidents; use durable paging if history can exceed the API limit.
    response = httpx.get(APP_URL + '/incidents', params={'limit': 500}, timeout=10, follow_redirects=False)
    response.raise_for_status()
    summaries = response.json()
    if not isinstance(summaries, list) or any(not isinstance(summary, dict) for summary in summaries):
        raise RuntimeError('The incident service returned an invalid incident list')
    for summary in summaries:
        target = summary.get('target') or {}
        if target.get('dag_id') != dag_id or (run_id and target.get('run_id') != run_id):
            continue
        response = httpx.get(APP_URL + '/incidents/' + summary['incident_id'], timeout=10, follow_redirects=False)
        response.raise_for_status()
        incident = response.json()
        if not isinstance(incident, dict):
            raise RuntimeError('The incident service returned an invalid incident')
        active_plans = [plan for plan in incident.get('plans', []) if plan.get('status') in {'pending_approval', 'saved', 'approved', 'executing', 'verifying', 'needs_review'}]
        if setting_key:
            active_plans = [plan for plan in active_plans if any(
                operation.get('kind') == 'set_variable' and operation.get('setting_key') == setting_key
                for operation in plan.get('operations', [])
            )]
        operation_status = {
            item.get('operation', {}).get('operation_id'): item.get('status')
            for item in incident.get('operations', [])
        }
        active_plans = [plan for plan in active_plans if not (
            plan.get('status') in {'approved', 'executing'}
            and incident.get('status') == 'resolved'
            and plan.get('operations')
            and all(operation_status.get(operation.get('operation_id')) == 'succeeded' for operation in plan['operations'])
        )]
        if active_plans:
            raise RuntimeError('A conflicting plan needs review or is approved for this demo target')
        operations = incident.get('operations', [])
        if setting_key:
            operations = [operation for operation in operations if operation.get('operation', {}).get('kind') == 'set_variable' and operation.get('operation', {}).get('setting_key') == setting_key]
        if any(operation.get('status') in {'submitted', 'unknown'} for operation in operations):
            raise RuntimeError('A conflicting operation is active for this demo target')


def stage_failure(dag_id):
    _, mode, retries = SCENARIOS[dag_id]
    if dag_id == 'web_analytics':
        with airflow_client() as client:
            response = client.patch('variables/web_analytics_user_column', json={'key': 'web_analytics_user_column', 'value': 'user_uuid'})
            if response.status_code == 404:
                response = client.post('variables', json={'key': 'web_analytics_user_column', 'value': 'user_uuid'})
            response.raise_for_status()
        print('Staged web_analytics_user_column=user_uuid for this controlled run.')
    elif dag_id not in {'market_feed_legacy'}:
        error_code = {'crm_sync': 'SALESFORCE_TIMEOUT', 'risk_scores': 'UPSTREAM_UNAVAILABLE', 'revenue_daily': 'DATA_CORRUPTION'}.get(dag_id, '')
        sql = (
            "INSERT INTO eval_scenario_state (dag_id,failure_mode,retry_count_remaining,error_code) "
            "VALUES ('%s','%s',%d,'%s') ON CONFLICT (dag_id) DO UPDATE SET "
            "failure_mode=EXCLUDED.failure_mode,retry_count_remaining=EXCLUDED.retry_count_remaining,"
            "error_code=EXCLUDED.error_code,updated_at=now()"
        ) % (dag_id, mode, retries, error_code)
        run(COMPOSE + ['exec', '-T', 'postgres', 'psql', '-v', 'ON_ERROR_STOP=1', '-U', os.environ['POSTGRES_USER'], '-d', 'airflow', '-c', sql])
        print(f'Staged {dag_id} failure mode={mode}; no other scenario row changed.')
    else:
        print('The supplied retired market DAG has a fixed failure and needs no state change.')
def trigger_and_follow(dag_id, timeout_minutes):
    task_id = SCENARIOS[dag_id][0]
    run_id = new_run_id()
    with airflow_client() as client:
        response = client.post(f'dags/{dag_id}/dagRuns', json={'dag_run_id': run_id, 'conf': {'source': 'codex_demo', 'demo_run_id': run_id}})
        response.raise_for_status()
        require_run_identity(run_id, response.json())
        print(f'Airflow run: {dag_id} / {run_id}; task: {task_id}')
        deadline = time.monotonic() + timeout_minutes * 60
        incident = None
        while time.monotonic() < deadline:
            run_doc = get_json(client, f'dags/{dag_id}/dagRuns/{run_id}')
            tasks = client.get(f'dags/{dag_id}/dagRuns/{run_id}/taskInstances')
            tasks.raise_for_status()
            task_document = tasks.json()
            rows = task_document.get('task_instances') if isinstance(task_document, dict) else None
            if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
                raise RuntimeError('Airflow returned an invalid task list')
            task = next((row for row in rows if row.get('task_id') == task_id), None)
            if task:
                print(f"Run state={run_doc.get('state')}; task state={task.get('state')}; observed try={task.get('try_number')}")
            incidents = httpx.get(APP_URL + '/incidents', params={'limit': 500}, timeout=10, follow_redirects=False)
            incidents.raise_for_status()
            summaries = incidents.json()
            if not isinstance(summaries, list) or any(not isinstance(summary, dict) for summary in summaries):
                raise RuntimeError('The incident service returned an invalid incident list')
            for summary in summaries:
                target = summary.get('target') or {}
                if target.get('dag_id') == dag_id and target.get('run_id') == run_id and target.get('task_id') == task_id:
                    full = httpx.get(APP_URL + '/incidents/' + summary['incident_id'], timeout=10, follow_redirects=False)
                    full.raise_for_status()
                    incident = full.json()
                    if not isinstance(incident, dict):
                        raise RuntimeError('The incident service returned an invalid incident')
                    break
            if incident and investigation_ready(incident):
                break
            time.sleep(10)
    if not incident:
        raise RuntimeError('Timed out before a matching callback produced a triage result')
    incident_id = incident['incident_id']
    print(f'Incident: {incident_id}')
    if not investigation_ready(incident):
        raise RuntimeError(f'Callback incident {incident_id} has no completed assessment before timeout')
    triage = incident['triage']
    if not triage.get('investigation_id') or not triage.get('assessment_id'):
        raise RuntimeError(f'Incident {incident_id} has no stored triage identity')
    print('Triage: ' + json.dumps(incident.get('triage'), sort_keys=True))
    print('Resolution: ' + json.dumps(incident.get('resolution'), sort_keys=True))
    print('Model calls: ' + json.dumps([
        {key: call.get(key) for key in ('call_id', 'investigation_id', 'agent', 'status', 'usage')}
        for call in incident.get('model_calls', [])
    ], sort_keys=True))
    if incident.get('plans'):
        print(f"Review plan(s) on {APP_URL}/")
    else:
        print('No recovery plan was stored.')
    print('Verified Phoenix spans: ' + json.dumps(verify_phoenix(incident), sort_keys=True))
    print('Phoenix project: http://localhost:6006/; filter: ' + phoenix_filter(incident_id))
    print('No plan was approved and no recovery operation was executed.')
    require_completed_assessments(incident)


def main():
    sys.stdout.reconfigure(line_buffering=True)
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('prepare')
    live = commands.add_parser('live')
    live.add_argument('--scenario', choices=SCENARIOS, default='web_analytics')
    live.add_argument('--timeout-minutes', type=int, default=45)
    live.add_argument('--acceptance', action='store_true', help='Run all six actual-model checks against controlled sample evidence')
    args = parser.parse_args()
    try:
        if args.command == 'prepare':
            prepare()
        elif args.acceptance:
            return model_acceptance()
        else:
            if args.timeout_minutes < 1 or args.timeout_minutes > 120:
                parser.error('--timeout-minutes must be between 1 and 120')
            assert_no_conflicting_plan(args.scenario, None, 'web_analytics_user_column' if args.scenario == 'web_analytics' else None)
            retries, retry_delay = native_retry_policy(args.scenario)
            print(f'Native retries remain enabled: {retries} retries with {retry_delay} delay.')
            free_model_settings()
            stage_failure(args.scenario)
            trigger_and_follow(args.scenario, args.timeout_minutes)
    except (RuntimeError, httpx.HTTPError, ValueError, KeyError) as error:
        print(f'Demo failed: {type(error).__name__}: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
