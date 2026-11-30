"""Run one queue worker. Investigation stays in the HTTP agent service."""
import logging
import time
from uuid import uuid4

import httpx

from app.integrations.airflow import AirflowAdapter, AirflowEvidenceError
from app.integrations.service_clients import resolver_url, triage_url
from app.workflows.events import AirflowWorker
from app.config import Settings
from app.observability.tracing import configure_tracing
from app.domain.models import ResolveDecision, TriageDecision
from app.storage.database import Store
from app.storage.worker import Worker


class HTTPInvestigator:
    def __init__(self, *, transport=None, base_url=None):
        self.client = httpx.Client(base_url=triage_url(base_url), transport=transport, timeout=135, follow_redirects=False)

    def __call__(self, event, incident):
        try:
            response = self.client.post('/internal/incidents/' + incident['incident_id'] + '/investigate')
            response.raise_for_status()
            if len(response.content) > 16000:
                raise ValueError('Excessive investigation response')
            decision = TriageDecision.model_validate(response.json())
            if decision.incident_id != incident['incident_id'] or decision.target != event.target:
                raise ValueError('The investigation response identifies another incident')
            return decision
        except (httpx.HTTPError, ValueError):
            raise AirflowEvidenceError('The triage service investigation is unavailable or invalid') from None

    def close(self):
        self.client.close()


class HTTPResolver:
    def __init__(self, *, transport=None, base_url=None):
        self.client = httpx.Client(base_url=resolver_url(base_url), transport=transport, timeout=135, follow_redirects=False)

    def __call__(self, job):
        try:
            response = self.client.post(
                '/internal/incidents/' + job['incident_id'] + '/resolve',
                json=job['document'],
            )
            response.raise_for_status()
            if len(response.content) > 16000:
                raise ValueError('Excessive resolution response')
            decision = ResolveDecision.model_validate(response.json())
            if decision.incident_id != job['incident_id']:
                raise ValueError('The resolution response identifies another incident')
            return decision
        except (httpx.HTTPError, ValueError):
            raise AirflowEvidenceError('The resolution service is unavailable or returned an invalid response') from None

    def close(self):
        self.client.close()


def main():
    settings = Settings.from_env()
    configure_tracing()
    store = Store(settings.database_url, settings.database_schema)
    store.initialize()
    worker = Worker(store, settings.daily_budget)
    adapter = AirflowAdapter()
    investigator = HTTPInvestigator()
    resolver = HTTPResolver()
    processor = AirflowWorker(worker, adapter, investigator=investigator, resolver=resolver, lease_seconds=180)
    worker_id = 'worker-' + uuid4().hex
    try:
        while True:
            try:
                result = processor.run_once(worker_id)
            except Exception:
                logging.error('Worker processing stopped for one job. Read the stored incident and operation records.')
                result = None
            if result is None:
                time.sleep(1)
    finally:
        investigator.close()
        resolver.close()
        adapter.client.close()


if __name__ == '__main__':
    main()
