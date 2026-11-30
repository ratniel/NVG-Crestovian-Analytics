import asyncio
import json
from datetime import datetime
from pathlib import Path

_DATA = Path(__file__).resolve().parents[2] / 'mock_data'
_CATALOG = {entry['pipeline_id']: entry for entry in json.loads((_DATA / 'pipeline_catalog.json').read_text())}


def catalog_entry(pipeline_id):
    return _CATALOG.get(pipeline_id)


def pipeline_for_dag(dag_id):
    for entry in _CATALOG.values():
        if entry['dag_id'] == dag_id:
            return entry['pipeline_id']
    return None


def run_history(pipeline_id, as_of):
    history = json.loads((_DATA / 'run_history.json').read_text())
    entries = []
    for entry in history.get(pipeline_id, []):
        completed = entry.get('completed_at')
        if completed and datetime.fromisoformat(completed.replace('Z', '+00:00')) <= as_of:
            entries.append(entry)
    entries.sort(key=lambda entry: entry['completed_at'], reverse=True)
    return entries[:7]


def triage_event(event, *, runner=None, incident_id=None):
    from app.agents.runtime import AgentRunner
    from app.config import Settings
    from app.domain.models import PipelineEvent
    from app.storage.database import Store
    from app.storage.worker import Worker

    event = PipelineEvent.model_validate(event)
    if runner is None:
        settings = Settings.from_env()
        store = Store(settings.database_url, settings.database_schema)
        store.initialize()
        worker = Worker(store, settings.daily_budget)
        incident = worker.intake_event(event)
        incident_id = incident['incident_id']
        runner = AgentRunner(worker)
    if incident_id is None:
        raise ValueError('An incident ID is required for the shared budget')
    return asyncio.run(runner.triage(event, incident_id, background=False))
