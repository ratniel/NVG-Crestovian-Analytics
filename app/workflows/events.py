"""Process captured Airflow callbacks and approved execution jobs."""
import inspect

from app.integrations.airflow import AirflowEvidenceError
from app.domain.models import AttemptRecord, PipelineEvent
from app.domain.policy import event_route, get_policy
from app.workflows.recovery import RecoveryExecutor


class AirflowWorker:
    def __init__(self, worker, adapter, investigator=None, lease_seconds=180, resolver=None):
        self.worker = worker
        self.adapter = adapter
        self.investigator = investigator
        self.resolver = resolver
        self.lease_seconds = lease_seconds
        self.executor = RecoveryExecutor(worker, adapter)

    def _route(self, event, incident_id):
        policy = get_policy(event.pipeline_type)
        urgent = policy.urgent_reason(event) if policy else 'Unknown pipeline type'
        if urgent:
            return 'escalated', urgent, False
        snapshot = self.adapter.snapshot(event.target)
        if snapshot.target.observed_try_number > event.target.observed_try_number:
            return 'resolved' if snapshot.state == 'success' else 'stale', 'A later task attempt supersedes this callback', False
        policy_event = event
        if hasattr(self.adapter, 'policy_event'):
            policy_event = self.adapter.policy_event(event)
        status, reason = event_route(policy_event, snapshot)
        deferred = snapshot.target.observed_try_number < event.target.observed_try_number or snapshot.state in {'running', 'queued', 'scheduled', 'none', 'restarting'}
        if status == 'escalated':
            deferred = False
        if status == 'queued':
            prior = self.worker.prior_recovery(event.target)
            if any(record['status'] in {'submitted', 'unknown', 'succeeded'} for record in prior):
                return 'escalated', 'The approved recovery failed. No further automatic clear is permitted.', False
        return status, reason, deferred

    def capture(self, event):
        event = PipelineEvent.model_validate(event)
        # Persist first. The callback can precede Airflow's task-state commit.
        incident = self.worker.intake_event(event)
        incident_id = incident['incident_id']
        if incident.get('event_duplicate'):
            self.worker.queue_job('check_event:' + event.event_id, incident_id, 'check_event', {'event_id': event.event_id})
            return incident
        if event.target and incident.get('target', {}).get('observed_try_number', 0) > event.target.observed_try_number:
            return incident
        if event.target is None:
            return incident
        try:
            status, reason, deferred = self._route(event, incident_id)
        except AirflowEvidenceError:
            status, reason, deferred = 'needs_review', 'The live callback state is unavailable', True
        if deferred:
            self.worker.queue_job('check_event:' + event.event_id, incident_id, 'check_event', {'event_id': event.event_id})
        elif status == 'queued':
            self.worker.queue_job('investigate:' + incident_id, incident_id, 'investigate', {})
        return self.worker.update_incident(incident_id, status, reason=reason)

    def incident_event(self, incident, event_id=None):
        events = incident['events']
        if event_id:
            events = [event for event in events if event['event_id'] == event_id]
        if not events:
            raise AirflowEvidenceError('The captured callback is missing')
        latest = max(events, key=lambda event: ((event.get('target') or {}).get('observed_try_number', 0), event['timestamp']))
        event = PipelineEvent.model_validate(latest)
        attempts = {record.try_number: record for record in event.attempt_history or []}
        if event.target:
            for source in incident['events']:
                previous = PipelineEvent.model_validate(source)
                if previous.target and previous.target.task_key() == event.target.task_key() and 0 < previous.target.observed_try_number < event.target.observed_try_number and previous.timestamp <= event.timestamp:
                    attempts[previous.target.observed_try_number] = AttemptRecord(try_number=previous.target.observed_try_number, state=previous.status, observed_at=previous.timestamp, evidence_refs=['event:' + previous.event_id])
        if attempts:
            event.attempt_history = [attempts[number] for number in sorted(attempts)]
        return event

    def run_once(self, worker_id):
        job = self.worker.claim_job(worker_id, lease_seconds=self.lease_seconds)
        if job is None:
            return None
        deferred = False
        try:
            kind = job['kind']
            document = job['document']
            if kind == 'execute':
                result = self.executor.execute(document['plan_id'], document['version'])
            elif kind == 'resolve':
                if self.resolver is None:
                    raise AirflowEvidenceError('No resolution service is configured')
                result = self.resolver(job)
                result_document = result.model_dump(mode='json') if hasattr(result, 'model_dump') else result
                self.worker.record_activity(job['incident_id'], {'kind': 'resolution_result', 'result': result_document})
            elif kind == 'verify':
                result = self.executor.verify(document['plan_id'], document['version'])
                deferred = result['status'] == 'verifying'
            elif kind in {'check_event', 'investigate'}:
                incident = self.worker.get_incident(job['incident_id'])
                event = self.incident_event(incident, document.get('event_id'))
                current = self.incident_event(incident)
                if event.target and current.target and event.target.observed_try_number < current.target.observed_try_number:
                    self.worker.finish_job(job['job_id'], worker_id, job['delivery_attempts'])
                    return incident
                if incident['status'] in {'verifying', 'resolved', 'escalated', 'pending_approval', 'saved', 'approved'}:
                    self.worker.finish_job(job['job_id'], worker_id, job['delivery_attempts'])
                    return incident
                status, reason, deferred = self._route(event, incident['incident_id'])
                result = self.worker.update_incident(incident['incident_id'], status, reason=reason)
                if not deferred and status == 'queued':
                    if kind == 'check_event':
                        self.worker.queue_job('investigate:' + incident['incident_id'], incident['incident_id'], 'investigate', {})
                    elif self.investigator:
                        assessment = self.investigator(event, result)
                        if inspect.isawaitable(assessment):
                            raise ValueError('The synchronous worker requires a synchronous investigator')
                        self.worker.record_activity(incident['incident_id'], {'kind': 'investigation_result', 'result': assessment.model_dump(mode='json') if hasattr(assessment, 'model_dump') else assessment})
                    else:
                        result = self.worker.update_incident(incident['incident_id'], 'needs_review', reason='No investigator is configured')
            else:
                raise AirflowEvidenceError('Unknown worker job kind')
        except AirflowEvidenceError as error:
            result = self.worker.update_incident(job['incident_id'], 'needs_review', reason=str(error))
            deferred = job['kind'] == 'check_event'
        except Exception:
            # A submission intent survives a worker error. Never repeat an uncertain write.
            self.worker.update_incident(job['incident_id'], 'needs_review', reason='Worker processing stopped. Inspect stored operation records.')
            self.worker.finish_job(job['job_id'], worker_id, job['delivery_attempts'], status='needs_review')
            raise
        if deferred:
            self.worker.defer_job(job['job_id'], worker_id, job['delivery_attempts'])
        else:
            self.worker.finish_job(job['job_id'], worker_id, job['delivery_attempts'])
        return result
