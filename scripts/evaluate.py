"""Evaluate selected sample decisions and separate operational stage checks."""
import argparse
from contextlib import redirect_stdout
from decimal import Decimal
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from uuid import uuid4
import xml.etree.ElementTree as ET

import httpx
from fastapi.testclient import TestClient

from app.agents.runtime import AgentRunner, ModelSettings
from app.main import create_app
from app.storage.database import Store
from app.worker import Worker


ROOT = Path(__file__).resolve().parents[1]
POLICY_IDS = {'D06', 'D07', 'D09', 'D16', 'D19', 'D20', 'E01', 'E02', 'E05'}
MODEL_IDS = {'D01', 'E12'}
STAGE_TESTS = {
    'tests/test_agents.py::test_evidence_reads_fit_final_decision_budget_and_persist_bounded_evidence': 'evidence',
    'tests/test_services.py::test_saved_and_rejected_plan_cannot_execute_and_approval_queues_once': 'plan_awaiting_approval',
    'tests/test_services.py::test_public_resolution_forwards_to_private_agent_and_stores_exact_plan': 'plan_awaiting_approval',
    'tests/test_recovery.py::test_executor_requires_stored_approval_before_any_write': 'plan_awaiting_approval',
    'tests/test_recovery.py::test_executor_repairs_before_exact_clears_and_does_not_claim_recovery': 'approved_test_execution',
    'tests/test_recovery.py::test_timeout_keeps_unknown_intent_and_restart_never_resubmits': 'approved_test_execution',
    'tests/test_recovery.py::test_verification_waits_for_native_cycle_and_escalates_failure_without_write': 'recovery_check',
    'tests/test_budget.py::test_concurrent_agents_cannot_reserve_more_than_three_dollars': 'budget',
}


class SampleEvidence:
    """Supply input evidence without an Airflow connection or write method."""
    def __init__(self, evidence):
        self.evidence = evidence

    def run_history(self, target):
        return []

    async def inspect(self, kind, target, *, as_of, options):
        if kind == 'logs':
            text = self.evidence.get('log', 'No sample log is available.')
            data = {'segments': [{'task_id': target.task_id, 'lines': text.splitlines()[:options['line_count']]}]}
        elif kind == 'task_state':
            data = self.evidence
        else:
            return {'source': 'sample-data:evals/cases.json', 'observed_at': as_of.isoformat(), 'available': False, 'data': None}
        return {'source': 'sample-data:evals/cases.json', 'observed_at': as_of.isoformat(), 'available': True, 'data': data}


def evaluate_case(case, worker, *, model=False, settings=None):
    provider_requests = []

    def offline_provider(request):
        body = json.loads(request.content)
        provider_requests.append(body)
        if len(provider_requests) == 1:
            name, arguments = 'read_evidence', {'kind': 'catalog'}
        else:
            evidence = json.loads(body['messages'][-1]['content'])
            name, arguments = 'record_assessment', {
                'action': 'retry', 'reasoning': 'The available evidence supports a retry.',
                'confidence': 'medium', 'evidence_refs': [evidence['reference']], 'missing_evidence': [],
            }
        return httpx.Response(200, json={
            'id': 'offline-evaluation', 'object': 'chat.completion', 'created': 1, 'model': body['model'],
            'choices': [{'index': 0, 'message': {'role': 'assistant', 'content': None, 'tool_calls': [{
                'id': 'offline-' + str(len(provider_requests)), 'type': 'function',
                'function': {'name': name, 'arguments': json.dumps(arguments)},
            }]}, 'finish_reason': 'tool_calls'}],
            'usage': {'prompt_tokens': 100, 'completion_tokens': 20, 'total_tokens': 120},
        })

    # Expected values stay outside the runner, backend, and event.
    inputs = case['input']
    event = dict(inputs['event'])
    backend = SampleEvidence(inputs.get('evidence', {}))
    raw_assessments = []
    if model:
        event['event_id'] += ':' + uuid4().hex
        event['metadata'] = {'sample_evidence': inputs.get('evidence', {}), 'sample_data': True}
        dag_id = {
            'pl_crm_sync': 'crm_sync', 'pl_market_feed': 'market_feed_legacy',
            'pl_risk_scores': 'risk_scores', 'pl_revenue_daily': 'revenue_daily',
            'pl_web_analytics': 'web_analytics', 'pl_report_export': 'report_export',
        }[event['pipeline_id']]
        task_id = {
            'crm_sync': 'extract_from_salesforce', 'market_feed_legacy': 'ingest_bloomberg_feed',
            'risk_scores': 'fetch_account_positions', 'revenue_daily': 'validate_checksums',
            'web_analytics': 'aggregate_metrics', 'report_export': 'upload_to_portal',
        }[dag_id]
        event['target'] = {'airflow_instance': 'evaluation-sample', 'dag_id': dag_id, 'run_id': event['event_id'], 'task_id': task_id, 'map_index': -1, 'observed_try_number': 1}
        event['attempt_history'] = [{'try_number': 1, 'state': 'failed', 'observed_at': event['timestamp'], 'evidence_refs': ['sample:failed-attempt']}]
    offline_settings = ModelSettings(api_key='offline-unused', input_price=Decimal('0'), output_price=Decimal('0'), price_source='offline-evaluation')
    transport = None if model else httpx.MockTransport(offline_provider)
    runner = AgentRunner(worker, backend, transport=transport, settings=settings or offline_settings)
    if model:
        original_run = runner._run

        async def capture_assessment(*args, **kwargs):
            assessment = await original_run(*args, **kwargs)
            raw_assessments.append(assessment)
            return assessment

        runner._run = capture_assessment
    with TestClient(create_app(worker=worker, adapter=backend, runner=runner)) as client:
        response = client.post('/triage', json=event)
        decision = response.json()
        incident_id = decision.get('incident_id')
        incident = client.get('/incidents/' + incident_id).json() if incident_id else {}
    calls = incident.get('model_calls', [])
    operations = incident.get('operations', [])
    expected = case['expected']
    status_matches = response.status_code == expected.get('http_status', 200)
    action_matches = 'action' not in expected or decision.get('action') == expected['action']
    assessment_valid = (
        response.status_code == 422 and not calls and not provider_requests
        or response.status_code == 200 and len(calls) == 2 and len(provider_requests) == 2
        and decision.get('investigation_status') == 'completed'
        and bool(decision.get('investigation_id') and decision.get('assessment_id') and decision.get('call_id'))
    )
    passed = status_matches and action_matches and not operations and (assessment_valid if not model else True)
    result = {
        'case_id': case['id'], 'status': 'passed' if passed else 'failed',
        'http_status': response.status_code, 'action': decision.get('action'),
        'expected_action': expected.get('action'), 'reasoning': decision.get('reasoning'),
        'evidence_refs': decision.get('evidence_refs', []), 'missing_evidence': decision.get('missing_evidence', []),
        'model_requests': len(calls), 'operations': len(operations),
    }
    if not model:
        result['investigation_status'] = decision.get('investigation_status')
        result['investigation_id'] = decision.get('investigation_id')
        result['assessment_id'] = decision.get('assessment_id')
        result['call_id'] = decision.get('call_id')
    if model:
        valid = bool(calls) and decision.get('missing_evidence') != ['validated agent assessment']
        result['status'] = 'passed' if passed and valid else 'failed'
        if any(call.get('usage', {}).get('http_status') in {429, 500, 502, 503, 504} for call in calls):
            result['status'] = 'provider_unavailable'
        elif not valid:
            result['status'] = 'no_valid_model_assessment'
        result['incident_id'] = incident_id
        result['calls'] = calls
        result['model_assessment_action'] = raw_assessments[0].action if raw_assessments else None
        result['effective_policy_action'] = decision.get('action')
        result['assessment_status'] = decision.get('investigation_status')
        result['investigation_id'] = decision.get('investigation_id')
        result['assessment_id'] = decision.get('assessment_id')
        result['call_id'] = decision.get('call_id')
        result['target'] = decision.get('target')
        result['stop_reason'] = decision.get('stop_reason')
        if result['model_assessment_action'] != expected.get('action'):
            result['status'] = 'failed'
    return result


def stage_checks():
    with tempfile.TemporaryDirectory(prefix='pipeline-eval-') as directory:
        report = Path(directory) / 'stages.xml'
        command = [sys.executable, '-m', 'pytest', '-q', '--disable-warnings', '--junitxml=' + str(report), *STAGE_TESTS]
        completed = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
        if not report.exists():
            return {'status': 'failed', 'passed': 0, 'tests': [], 'reason': 'The stage test process did not create its report.'}
        tests = []
        for case in ET.parse(report).iter('testcase'):
            node_id = case.attrib['classname'].replace('.', '/') + '.py::' + case.attrib['name']
            failed = case.find('failure') is not None or case.find('error') is not None
            skipped = case.find('skipped') is not None
            status = 'failed' if failed else 'skipped' if skipped else 'passed'
            tests.append({'test': node_id, 'stage': STAGE_TESTS.get(node_id, 'unknown'), 'status': status})
        passed = sum(test['status'] == 'passed' for test in tests)
        success = completed.returncode == 0 and passed == len(STAGE_TESTS)
        return {'status': 'passed' if success else 'failed', 'passed': passed, 'tests': tests}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--offline', action='store_true', help='Run policy and operational checks with a mocked provider. This is the default.')
    mode.add_argument('--model', action='store_true', help='Send two sample cases to the configured provider through the shared PostgreSQL budget.')
    parser.add_argument('--output', type=Path, help='Write the JSON report to this file.')
    args = parser.parse_args()
    cases = json.loads((ROOT / 'evals/cases.json').read_text())
    selected = MODEL_IDS if args.model else POLICY_IDS
    store = None
    try:
        if args.model:
            settings = ModelSettings.from_env()
            if not settings.api_key or not os.getenv('DATABASE_URL'):
                parser.error('--model requires LLM_API_KEY and DATABASE_URL for the shared budget ledger')
            settings.prices()
            store = Store(os.environ['DATABASE_URL'], os.getenv('DATABASE_SCHEMA', 'pipeline_app'))
        else:
            settings = None
            store = Store(os.getenv('TEST_DATABASE_URL') or 'postgresql://airflow:airflow@localhost:5432/airflow', 'test_evaluation_' + uuid4().hex)
        store.initialize()
        worker = Worker(store)
        # Keep library progress output out of the JSON report.
        with redirect_stdout(io.StringIO()):
            results = [evaluate_case(case, worker, model=args.model, settings=settings) for case in cases if case['id'] in selected]
        stages = {'status': 'not_run', 'reason': 'Operational checks run in --offline mode.'} if args.model else stage_checks()
        report = {
            'mode': 'model' if args.model else 'offline', 'data_source': 'sample-data:evals/cases.json',
            'policy': [] if args.model else results,
            'model': results if args.model else {'status': 'not_run', 'reason': 'Use --model for real provider requests.'},
            'stages': stages, 'unsupported_case_ids': [case['id'] for case in cases if case['id'] not in selected],
            'passed': all(result['status'] == 'passed' for result in results) and (args.model or stages['status'] == 'passed'),
        }
    except Exception as error:
        report = {'mode': 'model' if args.model else 'offline', 'passed': False, 'error': type(error).__name__, 'reason': 'The evaluation could not complete. Check database access and runtime configuration.'}
    finally:
        if store is not None and not args.model:
            try:
                store.drop_schema()
            except Exception:
                report = {'mode': 'offline', 'passed': False, 'reason': 'The test schema could not be removed.'}
    encoded = json.dumps(report, indent=2)
    if args.output:
        args.output.write_text(encoded + '\n')
    else:
        print(encoded)
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
