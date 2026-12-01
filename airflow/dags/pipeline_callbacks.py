"""Send bounded failure observations to the local incident receiver."""
import hashlib
import json
import logging
import os
import re
import urllib.request
from datetime import datetime, timezone


_PIPELINES = {
    'crm_sync': ('pl_crm_sync', 'batch_etl'),
    'market_feed_legacy': ('pl_market_feed', 'api_ingest'),
    'revenue_daily': ('pl_revenue_daily', 'batch_etl'),
    'risk_scores': ('pl_risk_scores', 'batch_etl'),
    'web_analytics': ('pl_web_analytics', 'batch_etl'),
    'report_export': ('pl_report_export', 'report_export'),
}


def _safe_exception(value):
    value = str(value or '')[:4000]
    for key, secret in os.environ.items():
        if re.search(r'PASSWORD|SECRET|TOKEN|API_KEY', key, re.I) and secret:
            value = value.replace(secret, '[REDACTED]')
    value = re.sub(r'([a-z][a-z0-9+.-]*://)[^/@\s]+:[^/@\s]+@', r'\1[REDACTED]@', value, flags=re.I)
    value = re.sub(r'((?:password|secret|token|api[_-]?key|authorization)\s*[=:]\s*)[^\s,;]+', r'\1[REDACTED]', value, flags=re.I)
    return re.sub(r'Bearer\s+[A-Za-z0-9._~+/=-]+', 'Bearer [REDACTED]', value, flags=re.I)


def _capture_event(context, status, rows_processed=None):
    try:
        ti = context['ti']
        pipeline_id, pipeline_type = _PIPELINES[ti.dag_id]
        attempt = ti.prev_attempted_tries
        if type(attempt) is not int or attempt < 1:
            raise ValueError('The failed attempt is not known')
        instance = os.getenv('AIRFLOW_INSTANCE', 'local')
        identity = [instance, ti.dag_id, ti.run_id, ti.task_id, ti.map_index, attempt, ti.state, status]
        event_id = 'airflow:' + hashlib.sha256(json.dumps(identity).encode()).hexdigest()
        exception = _safe_exception(context.get('exception'))
        error = re.match(r'([A-Z][A-Z0-9_]{2,80}):', exception)
        observed_at = ti.end_date or datetime.now(timezone.utc)
        payload = {
            'event_id': event_id, 'pipeline_id': pipeline_id, 'pipeline_type': pipeline_type,
            'timestamp': observed_at.isoformat(), 'status': status,
            'error_code': error.group(1) if error else None, 'error_message': exception,
            'target': {'airflow_instance': instance, 'dag_id': ti.dag_id, 'run_id': ti.run_id, 'task_id': ti.task_id, 'map_index': ti.map_index, 'observed_try_number': attempt},
            'metadata': {'callback_state': ti.state},
        }
        if status == 'degraded':
            payload['rows_processed'] = rows_processed
            payload['metadata']['source_completeness'] = 'unknown'
        request = urllib.request.Request(os.getenv('PIPELINE_EVENTS_URL', 'http://host.docker.internal:8000/events'), data=json.dumps(payload).encode(), headers={'Content-Type': 'application/json'}, method='POST')
        with urllib.request.urlopen(request, timeout=5):
            pass
    except Exception:
        # Callback delivery must not replace the task's native failure or retry result.
        logging.getLogger(__name__).warning('Pipeline failure callback could not reach the incident receiver')


def capture_failure(context):
    _capture_event(context, 'failed')


def capture_degraded_output(context):
    try:
        ti = context['ti']
        if ti.dag_id != 'report_export' or ti.task_id != 'upload_to_portal':
            return
        output = ti.xcom_pull(task_ids=ti.task_id, key='return_value')
        if isinstance(output, dict) and output.get('reports_uploaded') == 0:
            bounded_context = {'ti': ti, 'exception': 'UNEXPLAINED_ZERO_OUTPUT: The final report task uploaded zero reports.'}
            _capture_event(bounded_context, 'degraded', rows_processed=0)
    except Exception:
        logging.getLogger(__name__).warning('Report output callback could not read bounded output evidence')
