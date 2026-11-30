"""Keep live, as-of run history separate from sample data."""
import asyncio
from datetime import datetime, timezone

from app.integrations.airflow import AirflowEvidenceError
from app.integrations.catalog import run_history


async def history_evidence(event, backend):
    if event.target is None:
        data = run_history(event.pipeline_id, event.timestamp)
        return {'source': 'sample-data:mock_data/run_history.json', 'observed_at': datetime.now(timezone.utc).isoformat(), 'as_of': event.timestamp.isoformat(), 'data': data, 'available': bool(data)}
    document = {'source': 'airflow:dag_run_history', 'observed_at': datetime.now(timezone.utc).isoformat(), 'as_of': event.timestamp.isoformat(), 'data': [], 'available': False}
    if backend is None or not hasattr(backend, 'run_history'):
        return {**document, 'reason': 'Live run history is unavailable'}
    try:
        rows = await asyncio.to_thread(backend.run_history, event.target)
        history = []
        for row in rows:
            completed_value = row.get('end_date')
            if not completed_value:
                continue
            completed = datetime.fromisoformat(completed_value.replace('Z', '+00:00'))
            if completed.tzinfo is None:
                raise ValueError('The completion time requires a timezone')
            if completed > event.timestamp:
                continue
            history.append({'run_id': row['dag_run_id'], 'status': 'succeeded' if row['state'] == 'success' else row['state'], 'completed_at': completed.astimezone(timezone.utc).isoformat()})
        history.sort(key=lambda row: row['completed_at'], reverse=True)
        return {**document, 'data': history[:7], 'available': bool(history)}
    except (AirflowEvidenceError, ValueError, TypeError, KeyError):
        return {**document, 'reason': 'Live run history is unavailable or invalid'}
