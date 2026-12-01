from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import uuid4

from psycopg.types.json import Jsonb

from app.config import (
    DAILY_MODEL_BUDGET_USD,
    RESOLUTION_READ_LIMIT,
    RESOLUTION_REQUEST_LIMIT,
    TRIAGE_READ_LIMIT,
    TRIAGE_REQUEST_LIMIT,
)
from app.domain.models import AttemptRecord, PipelineEvent, RecoveryPlan, TaskSnapshot
from app.domain.policy import event_route, get_policy
from app.observability.redaction import redact
from app.storage.database import Store
from app.storage.investigations import InvestigationStore
from app.agents.context import InvestigationIdentity


class ConflictError(ValueError):
    pass


class BudgetExceeded(ValueError):
    pass


def utc_now():
    return datetime.now(timezone.utc)


def utc_time(value):
    value = value or utc_now()
    if value.tzinfo is None:
        raise ValueError('The time must include a timezone')
    return value.astimezone(timezone.utc)


class Worker:
    def __init__(self, store: Store, daily_budget=DAILY_MODEL_BUDGET_USD):
        self.store = store
        self.daily_budget = Decimal(str(daily_budget))

    def intake_event(self, event: PipelineEvent, snapshot: TaskSnapshot | None = None, *, enqueue=True):
        event = PipelineEvent.model_validate(event)
        status, reason = event_route(event, snapshot)
        identity = event.target.task_key() if event.target else 'event:' + event.event_id
        document = redact(event.model_dump(mode='json'))
        with self.store.transaction() as connection:
            connection.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))', ('event:' + event.event_id,))
            # The target lock also serializes distinct event IDs for the same task.
            connection.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))', (identity,))
            previous = connection.execute('SELECT incident_id, source_document FROM events WHERE event_id=%s', (event.event_id,)).fetchone()
            if previous:
                if previous['source_document'] != document:
                    raise ConflictError('The event ID already identifies different evidence')
                return {**self._incident(connection, previous['incident_id']), 'event_duplicate': True}
            if status == 'queued' and event.status == 'failed' and event.target:
                recovery = connection.execute("SELECT status FROM operations WHERE resource_key=%s AND kind='rerun_task' AND status IN ('submitted','unknown','succeeded') ORDER BY created_at DESC LIMIT 1", (identity,)).fetchone()
                if recovery:
                    status = 'escalated' if recovery['status'] == 'succeeded' else 'needs_review'
                    reason = 'The approved recovery failed' if status == 'escalated' else 'The prior recovery result requires reconciliation'
            source_document = dict(document)
            prior_events = connection.execute('''SELECT e.document FROM events e JOIN incidents i USING (incident_id)
                WHERE i.target_key=%s ORDER BY e.captured_at''', (identity,)).fetchall()
            prior_attempts = {}
            for prior in prior_events:
                prior_event = PipelineEvent.model_validate(prior['document'])
                for attempt in prior_event.attempt_history or []:
                    if attempt.observed_at <= event.timestamp:
                        prior_attempts[attempt.try_number] = attempt.model_dump(mode='json')
                prior_target = prior_event.target
                if prior_target and event.target and 0 < prior_target.observed_try_number < event.target.observed_try_number and prior_event.timestamp <= event.timestamp:
                    attempt = AttemptRecord(try_number=prior_target.observed_try_number, state=prior_event.status, observed_at=prior_event.timestamp, evidence_refs=['event:' + prior_event.event_id])
                    prior_attempts[attempt.try_number] = attempt.model_dump(mode='json')
            if prior_attempts:
                for attempt in event.attempt_history or []:
                    prior_attempts[attempt.try_number] = attempt.model_dump(mode='json')
                document['attempt_history'] = [prior_attempts[number] for number in sorted(prior_attempts)]
            incident_id = str(uuid4())
            incident_document = {'target': document.get('target'), 'reason': reason}
            current = connection.execute('SELECT status, document FROM incidents WHERE target_key=%s', (identity,)).fetchone()
            stale_event = False
            if current and event.target and current['document'].get('target'):
                current_attempt = current['document']['target']['observed_try_number']
                stale_event = current_attempt > event.target.observed_try_number
            if stale_event:
                urgent_event = status == 'escalated'
                status = 'escalated' if urgent_event else current['status']
                incident_document = dict(current['document'])
                if urgent_event:
                    incident_document['reason'] = reason
            row = connection.execute('''INSERT INTO incidents (incident_id, target_key, status, document)
                VALUES (%s,%s,%s,%s) ON CONFLICT (target_key) DO UPDATE
                SET status=EXCLUDED.status, document=EXCLUDED.document, updated_at=now()
                RETURNING incident_id''', (incident_id, identity, status, Jsonb(incident_document))).fetchone()
            incident_id = row['incident_id']
            connection.execute('INSERT INTO events (event_id,incident_id,document,source_document) VALUES (%s,%s,%s,%s)', (event.event_id, incident_id, Jsonb(document), Jsonb(source_document)))
            self._activity(connection, incident_id, {'kind': 'event', 'event_id': event.event_id, 'status': status, 'reason': reason})
            if enqueue and status == 'queued' and not stale_event:
                self._queue(connection, 'investigate:' + incident_id, incident_id, 'investigate', {})
            return self._incident(connection, incident_id)

    def open_incident(self, target):
        identity = target.task_key()
        document = {'target': target.model_dump(mode='json'), 'reason': 'Direct recovery plan request. Prior attempt history is incomplete.'}
        with self.store.transaction() as connection:
            connection.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))', (identity,))
            row = connection.execute("""INSERT INTO incidents (incident_id,target_key,status,document)
                VALUES (%s,%s,'needs_review',%s) ON CONFLICT (target_key) DO NOTHING RETURNING incident_id""", (str(uuid4()), identity, Jsonb(document))).fetchone()
            if row is None:
                row = connection.execute('SELECT incident_id FROM incidents WHERE target_key=%s', (identity,)).fetchone()
            else:
                self._activity(connection, row['incident_id'], {'kind': 'resolution_request', 'target': document['target']})
            return self._incident(connection, row['incident_id'])

    def _activity(self, connection, incident_id, document):
        connection.execute('INSERT INTO activity (incident_id, document) VALUES (%s,%s)', (incident_id, Jsonb(redact(document))))

    def _queue(self, connection, job_id, incident_id, kind, document):
        connection.execute('INSERT INTO jobs (job_id,incident_id,kind,document) VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING', (job_id, incident_id, kind, Jsonb(document)))

    def _incident(self, connection, incident_id):
        incident = connection.execute('SELECT * FROM incidents WHERE incident_id=%s', (incident_id,)).fetchone()
        if incident is None:
            raise KeyError(incident_id)
        result = dict(incident['document'])
        result.update(incident_id=incident_id, status=incident['status'])
        for table in ('events', 'activity', 'plans', 'operations'):
            order = 'captured_at' if table == 'events' else 'activity_id' if table == 'activity' else 'version' if table == 'plans' else 'created_at'
            columns = 'document, status' if table == 'plans' else 'document'
            rows = connection.execute(f'SELECT {columns} FROM {table} WHERE incident_id=%s ORDER BY {order}', (incident_id,)).fetchall()
            result[table] = []
            for row in rows:
                document = dict(row['document'])
                if table == 'plans':
                    document['status'] = row['status']
                result[table].append(document)
        return result

    def get_incident(self, incident_id):
        with self.store.transaction() as connection:
            return self._incident(connection, incident_id)

    def list_incidents(self, limit=100):
        if not 1 <= limit <= 500:
            raise ValueError('The limit must be between 1 and 500')
        with self.store.transaction() as connection:
            rows = connection.execute('SELECT incident_id FROM incidents ORDER BY updated_at DESC LIMIT %s', (limit,)).fetchall()
            return [self._incident(connection, row['incident_id']) for row in rows]

    def list_incident_summaries(self, limit=100):
        """Return bounded dashboard data with a fixed number of batched reads."""
        if not 1 <= limit <= 500:
            raise ValueError('The limit must be between 1 and 500')
        with self.store.transaction() as connection:
            incidents = connection.execute(
                'SELECT incident_id, status, document, updated_at FROM incidents ORDER BY updated_at DESC LIMIT %s',
                (limit,),
            ).fetchall()
            if not incidents:
                return []
            incident_ids = [row['incident_id'] for row in incidents]
            events = connection.execute(
                '''SELECT DISTINCT ON (incident_id) incident_id, document FROM events
                   WHERE incident_id = ANY(%s) ORDER BY incident_id, captured_at DESC''',
                (incident_ids,),
            ).fetchall()
            activities = connection.execute(
                '''SELECT DISTINCT ON (incident_id) incident_id, document FROM activity
                   WHERE incident_id = ANY(%s) ORDER BY incident_id, activity_id DESC''',
                (incident_ids,),
            ).fetchall()
            plans = connection.execute(
                '''SELECT DISTINCT ON (p.incident_id) p.incident_id, p.document, p.status, pa.assessment_id
                   FROM plans AS p
                   LEFT JOIN plan_assessments AS pa
                     ON pa.plan_id=p.plan_id AND pa.version=p.version
                   LEFT JOIN LATERAL (
                       SELECT activity_id FROM activity
                       WHERE incident_id=p.incident_id
                         AND document->>'plan_id'=p.plan_id
                         AND document->>'version'=p.version::text
                       ORDER BY activity_id DESC LIMIT 1
                   ) AS latest ON TRUE
                   WHERE p.incident_id = ANY(%s)
                   ORDER BY p.incident_id, latest.activity_id DESC NULLS LAST, p.version DESC, p.plan_id''',
                (incident_ids,),
            ).fetchall()
            latest_event = {row['incident_id']: row['document'] for row in events}
            latest_activity = {row['incident_id']: row['document'] for row in activities}
            selected_plan = {}
            for row in plans:
                plan = dict(row['document'])
                plan['status'] = row['status']
                plan['assessment_id'] = row['assessment_id']
                selected_plan[row['incident_id']] = plan
            usage = self.agent_usage_by_incident(incident_ids, connection=connection)
            summaries = []
            for row in incidents:
                incident_id = row['incident_id']
                summary = dict(row['document'])
                summary.update(
                    incident_id=incident_id,
                    status=row['status'],
                    updated_at=row['updated_at'],
                    latest_event=latest_event.get(incident_id),
                    latest_activity=latest_activity.get(incident_id),
                    selected_plan=selected_plan.get(incident_id),
                    agent_usage=usage[incident_id],
                )
                summaries.append(summary)
            return summaries

    def agent_usage_by_incident(self, incident_ids, *, connection=None):
        """Aggregate request, read, and cost totals across each incident's investigations."""
        incident_ids = list(dict.fromkeys(incident_ids))
        if not incident_ids:
            return {}
        if connection is None:
            with self.store.transaction() as selected_connection:
                return self.agent_usage_by_incident(incident_ids, connection=selected_connection)

        rows = connection.execute(
            '''WITH selected_investigations AS (
                   SELECT investigation_id, incident_id, agent
                   FROM investigations WHERE incident_id = ANY(%s)
               ), request_counts AS (
                   SELECT requests.investigation_id, count(*) AS count
                   FROM investigation_model_requests AS requests
                   JOIN selected_investigations AS investigations USING (investigation_id)
                   GROUP BY requests.investigation_id
               ), read_counts AS (
                   SELECT reads.investigation_id, count(*) AS count
                   FROM investigation_evidence_reads AS reads
                   JOIN selected_investigations AS investigations USING (investigation_id)
                   GROUP BY reads.investigation_id
               ), investigation_usage AS (
                   SELECT investigations.incident_id, investigations.agent,
                          count(*) AS investigation_count,
                          sum(coalesce(request_counts.count, 0)) AS model_requests,
                          sum(coalesce(read_counts.count, 0)) AS tool_calls
                   FROM selected_investigations AS investigations
                   LEFT JOIN request_counts USING (investigation_id)
                   LEFT JOIN read_counts USING (investigation_id)
                   GROUP BY investigations.incident_id, investigations.agent
               ), call_usage AS (
                   SELECT incident_id, agent, count(*) AS model_calls,
                          count(*) FILTER (WHERE investigation_id IS NULL) AS unlinked_calls,
                          sum(maximum_cost) AS reserved_cost,
                          CASE WHEN bool_and(actual_cost IS NOT NULL) THEN sum(actual_cost) END AS actual_cost,
                          bool_and(actual_cost IS NOT NULL) AS actual_cost_known
                   FROM model_calls WHERE incident_id = ANY(%s)
                   GROUP BY incident_id, agent
               )
               SELECT coalesce(investigation_usage.incident_id, call_usage.incident_id) AS incident_id,
                      coalesce(investigation_usage.agent, call_usage.agent) AS agent,
                      coalesce(investigation_usage.investigation_count, 0) AS investigation_count,
                      coalesce(investigation_usage.model_requests, 0) AS model_requests,
                      coalesce(investigation_usage.tool_calls, 0) AS tool_calls,
                      coalesce(call_usage.model_calls, 0) AS model_calls,
                      coalesce(call_usage.unlinked_calls, 0) AS unlinked_calls,
                      coalesce(call_usage.reserved_cost, 0) AS reserved_cost,
                      CASE WHEN call_usage.model_calls IS NULL THEN 0 ELSE call_usage.actual_cost END AS actual_cost,
                      coalesce(call_usage.actual_cost_known, TRUE) AS actual_cost_known
               FROM investigation_usage FULL OUTER JOIN call_usage
                 USING (incident_id, agent)''',
            (incident_ids, incident_ids),
        ).fetchall()
        usage = {
            incident_id: {
                agent: {
                    'investigation_count': 0,
                    'model_requests': 0,
                    'model_request_limit': 0,
                    'tool_calls': 0,
                    'tool_call_limit': 0,
                    'model_calls': 0,
                    'reserved_cost': 0.0,
                    'actual_cost': 0.0,
                    'actual_cost_known': True,
                }
                for agent in ('triage', 'resolve')
            }
            for incident_id in incident_ids
        }
        request_limits = {'triage': TRIAGE_REQUEST_LIMIT, 'resolve': RESOLUTION_REQUEST_LIMIT}
        tool_limits = {'triage': TRIAGE_READ_LIMIT, 'resolve': RESOLUTION_READ_LIMIT}
        for row in rows:
            agent_usage = usage[row['incident_id']][row['agent']]
            investigations = row['investigation_count']
            agent_usage.update(
                investigation_count=investigations,
                model_requests=None if row['unlinked_calls'] else row['model_requests'],
                model_request_limit=None if row['unlinked_calls'] else investigations * request_limits[row['agent']],
                tool_calls=None if row['unlinked_calls'] else row['tool_calls'],
                tool_call_limit=None if row['unlinked_calls'] else investigations * tool_limits[row['agent']],
                model_calls=row['model_calls'],
                reserved_cost=float(row['reserved_cost']),
                actual_cost=None if row['actual_cost'] is None else float(row['actual_cost']),
                actual_cost_known=row['actual_cost_known'],
            )
        return usage

    def record_activity(self, incident_id, document):
        with self.store.transaction() as connection:
            self._activity(connection, incident_id, document)

    def update_incident(self, incident_id, status, **details):
        with self.store.transaction() as connection:
            row = connection.execute('UPDATE incidents SET status=%s, document=document || %s, updated_at=now() WHERE incident_id=%s RETURNING incident_id', (status, Jsonb(redact(details)), incident_id)).fetchone()
            if row is None:
                raise KeyError(incident_id)
            self._activity(connection, incident_id, {'kind': 'status', 'status': status, **details})
            return self._incident(connection, incident_id)

    def claim_job(self, worker_id, lease_seconds=60, now=None):
        if not worker_id or lease_seconds < 1:
            raise ValueError('A worker ID and a positive lease are required')
        now = utc_time(now)
        with self.store.transaction() as connection:
            row = connection.execute('''SELECT job_id FROM jobs WHERE status='queued'
                OR (status='processing' AND lease_until<=%s)
                ORDER BY created_at FOR UPDATE SKIP LOCKED LIMIT 1''', (now,)).fetchone()
            if row is None:
                return None
            return connection.execute('''UPDATE jobs SET status='processing', worker_id=%s,
                lease_until=%s, delivery_attempts=delivery_attempts+1 WHERE job_id=%s RETURNING *''', (worker_id, now + timedelta(seconds=lease_seconds), row['job_id'])).fetchone()

    def finish_job(self, job_id, worker_id, delivery_attempts, status='completed'):
        if status not in {'completed', 'needs_review', 'failed'}:
            raise ValueError('Invalid job status')
        with self.store.transaction() as connection:
            row = connection.execute('''UPDATE jobs SET status=%s, lease_until=NULL
                WHERE job_id=%s AND worker_id=%s AND delivery_attempts=%s AND status='processing' RETURNING *''', (status, job_id, worker_id, delivery_attempts)).fetchone()
            if row is None:
                raise ConflictError('The job claim is no longer current')
            return row

    def create_plan(self, plan: RecoveryPlan):
        return self._create_plan(plan, assessment_id=None)

    def create_plan_with_assessment(self, plan: RecoveryPlan, assessment_id: str):
        if not assessment_id:
            raise ValueError('A resolution assessment ID is required')
        return self._create_plan(plan, assessment_id=assessment_id)

    def _create_plan(self, plan: RecoveryPlan, *, assessment_id: str | None):
        plan = RecoveryPlan.model_validate(plan)
        document = redact(plan.model_dump(mode='json'))
        with self.store.transaction() as connection:
            incident = connection.execute('SELECT target_key FROM incidents WHERE incident_id=%s FOR UPDATE', (plan.incident_id,)).fetchone()
            if incident is None:
                raise KeyError(plan.incident_id)
            if incident['target_key'] != plan.target.task_key():
                raise ConflictError('The plan does not identify the incident task')
            assessment = None
            if assessment_id is not None:
                assessment = connection.execute(
                    '''SELECT assessments.assessment_id, assessments.incident_id, assessments.investigation_id,
                              assessments.document, investigations.agent
                       FROM assessments JOIN investigations USING (investigation_id)
                       WHERE assessments.assessment_id=%s FOR UPDATE OF assessments''',
                    (assessment_id,),
                ).fetchone()
                assessment_identity = assessment['document'].get('identity', {}) if assessment else {}
                if (
                    assessment is None
                    or assessment['incident_id'] != plan.incident_id
                    or assessment['agent'] != 'resolve'
                    or assessment_identity.get('assessment_id') != assessment_id
                    or assessment_identity.get('incident_id') != plan.incident_id
                    or assessment_identity.get('investigation_id') != assessment['investigation_id']
                    or assessment['document'].get('target') != plan.target.model_dump(mode='json')
                ):
                    raise ConflictError('The plan requires a matching resolution assessment')
            existing = connection.execute('SELECT document FROM plans WHERE plan_id=%s AND version=%s', (plan.plan_id, plan.version)).fetchone()
            if existing:
                if existing['document'] != document:
                    raise ConflictError('A stored plan version is immutable')
                if assessment_id is not None:
                    link = connection.execute(
                        'SELECT assessment_id FROM plan_assessments WHERE plan_id=%s AND version=%s',
                        (plan.plan_id, plan.version),
                    ).fetchone()
                    if link is None or link['assessment_id'] != assessment_id:
                        raise ConflictError('The stored plan assessment link is immutable')
                return existing['document']
            prior_owner = connection.execute('SELECT incident_id FROM plans WHERE plan_id=%s LIMIT 1', (plan.plan_id,)).fetchone()
            if prior_owner and prior_owner['incident_id'] != plan.incident_id:
                raise ConflictError('The plan ID belongs to another incident')
            latest = connection.execute('SELECT max(version) AS version FROM plans WHERE plan_id=%s', (plan.plan_id,)).fetchone()['version']
            if latest is not None and plan.version <= latest:
                raise ConflictError('The plan version must increase')
            connection.execute('INSERT INTO plans VALUES (%s,%s,%s,%s,%s)', (plan.plan_id, plan.version, plan.incident_id, plan.status, Jsonb(document)))
            if assessment is not None:
                prior_link = connection.execute(
                    'SELECT plan_id, version FROM plan_assessments WHERE assessment_id=%s',
                    (assessment_id,),
                ).fetchone()
                if prior_link:
                    raise ConflictError('The resolution assessment already identifies another plan')
                connection.execute(
                    '''INSERT INTO plan_assessments
                       (plan_id, version, incident_id, investigation_id, assessment_id)
                       VALUES (%s, %s, %s, %s, %s)''',
                    (plan.plan_id, plan.version, plan.incident_id, assessment['investigation_id'], assessment_id),
                )
            self._activity(connection, plan.incident_id, {'kind': 'plan', 'plan_id': plan.plan_id, 'version': plan.version})
            return document

    def _plan(self, connection, plan_id, version, lock=False):
        suffix = ' FOR UPDATE' if lock else ''
        row = connection.execute('SELECT * FROM plans WHERE plan_id=%s AND version=%s' + suffix, (plan_id, version)).fetchone()
        if row is None:
            raise KeyError((plan_id, version))
        document = dict(row['document'])
        document['status'] = row['status']
        return document

    def _lock_plan_in_incident_order(self, connection, plan_id, version):
        owner = connection.execute(
            'SELECT incident_id FROM plans WHERE plan_id=%s AND version=%s', (plan_id, version)
        ).fetchone()
        if owner is None:
            raise KeyError((plan_id, version))
        connection.execute('SELECT incident_id FROM incidents WHERE incident_id=%s FOR UPDATE', (owner['incident_id'],))
        return self._plan(connection, plan_id, version, lock=True)

    def get_plan(self, plan_id, version=None):
        with self.store.transaction() as connection:
            if version is None:
                version = connection.execute('SELECT max(version) AS version FROM plans WHERE plan_id=%s', (plan_id,)).fetchone()['version']
            plan = self._plan(connection, plan_id, version)
            row = connection.execute('SELECT document FROM approvals WHERE plan_id=%s AND version=%s', (plan_id, version)).fetchone()
            link = connection.execute(
                'SELECT assessment_id FROM plan_assessments WHERE plan_id=%s AND version=%s',
                (plan_id, version),
            ).fetchone()
            operations = connection.execute(
                '''SELECT document FROM operations
                   WHERE plan_id=%s AND version=%s ORDER BY created_at''',
                (plan_id, version),
            ).fetchall()
            incident = connection.execute(
                'SELECT document FROM incidents WHERE incident_id=%s',
                (plan['incident_id'],),
            ).fetchone()
            incident_document = incident['document'] if incident else {}
            same_verification = (
                incident_document.get('verification_plan_id') == plan_id
                and incident_document.get('verification_plan_version') == version
            )
            return {
                'plan': plan,
                'approval': row['document'] if row else None,
                'assessment_id': link['assessment_id'] if link else None,
                'operations': [record['document'] for record in operations],
                'verification': {
                    'status': incident_document.get('verification_status', 'unknown') if same_verification else 'unknown',
                    'observations': incident_document.get('output_evidence') if same_verification else None,
                },
            }

    def save_plan(self, plan_id, version):
        with self.store.transaction() as connection:
            plan = self._lock_plan_in_incident_order(connection, plan_id, version)
            latest = connection.execute('SELECT max(version) AS version FROM plans WHERE plan_id=%s', (plan_id,)).fetchone()['version']
            if latest != version:
                raise ConflictError('Only the latest stored version can be saved')
            if plan['status'] == 'needs_review' and not plan['executable']:
                self._activity(connection, plan['incident_id'], {'kind': 'saved', 'plan_id': plan_id, 'version': version})
            if plan['status'] in {'pending_approval', 'saved'}:
                connection.execute("UPDATE plans SET status='saved' WHERE plan_id=%s AND version=%s", (plan_id, version))
                self._activity(connection, plan['incident_id'], {'kind': 'saved', 'plan_id': plan_id, 'version': version})
                plan['status'] = 'saved'
            return plan

    def reject_plan(self, plan_id, version):
        with self.store.transaction() as connection:
            plan = self._lock_plan_in_incident_order(connection, plan_id, version)
            if plan['status'] == 'rejected':
                return plan
            latest = connection.execute('SELECT max(version) AS version FROM plans WHERE plan_id=%s', (plan_id,)).fetchone()['version']
            if latest != version:
                raise ConflictError('Only the latest stored version can be rejected')
            if plan['status'] not in {'pending_approval', 'saved', 'needs_review'}:
                raise ConflictError('Only a plan awaiting review can be rejected')
            approval = connection.execute('SELECT 1 FROM approvals WHERE plan_id=%s AND version=%s', (plan_id, version)).fetchone()
            if approval:
                raise ConflictError('An approved plan cannot be rejected')
            connection.execute("UPDATE plans SET status='rejected' WHERE plan_id=%s AND version=%s", (plan_id, version))
            self._activity(connection, plan['incident_id'], {'kind': 'rejected', 'plan_id': plan_id, 'version': version})
            plan['status'] = 'rejected'
            return plan

    def reject_plan_and_queue_resolution(
        self,
        *,
        plan_id: str,
        version: int,
        request_id: str,
        prior_assessment_id: str,
        reviewer_feedback: str | None = None,
    ) -> tuple[InvestigationIdentity, bool]:
        """Reject an unapproved current plan and queue one new investigation atomically."""
        if not request_id or not prior_assessment_id:
            raise ValueError("A new request ID and prior assessment ID are required")
        with self.store.transaction() as connection:
            plan = self._lock_plan_in_incident_order(connection, plan_id, version)
            identity, created = InvestigationStore.create_resolution_again_on(
                connection,
                incident_id=plan['incident_id'],
                request_id=request_id,
                prior_assessment_id=prior_assessment_id,
                reviewer_feedback=reviewer_feedback,
                source_plan_id=plan_id,
                source_plan_version=version,
            )
            if not created:
                if plan['status'] != 'rejected':
                    raise ConflictError('The request ID does not match a rejected plan')
                job_id = 'resolve:' + request_id
                expected_job = self._resolution_again_job(
                    request_id, prior_assessment_id, reviewer_feedback, plan_id, version,
                    identity.investigation_id,
                )
                queued = connection.execute(
                    'SELECT incident_id, kind, document FROM jobs WHERE job_id=%s',
                    (job_id,),
                ).fetchone()
                if queued is None or (queued['incident_id'], queued['kind'], queued['document']) != (
                    plan['incident_id'], 'resolve', expected_job,
                ):
                    raise ConflictError('The resolution request has no matching queued job')
                return identity, False
            latest = connection.execute(
                'SELECT max(version) AS version FROM plans WHERE plan_id=%s',
                (plan_id,),
            ).fetchone()['version']
            if latest != version:
                raise ConflictError('The selected plan version is no longer current')
            approval = connection.execute(
                'SELECT 1 FROM approvals WHERE plan_id=%s AND version=%s FOR UPDATE',
                (plan_id, version),
            ).fetchone()
            if approval:
                raise ConflictError('An approved plan cannot be rejected')
            if plan['status'] not in {'pending_approval', 'saved', 'needs_review'}:
                raise ConflictError('Only an unapproved plan awaiting review can be rejected')
            connection.execute(
                "UPDATE plans SET status='rejected' WHERE plan_id=%s AND version=%s",
                (plan_id, version),
            )
            self._activity(connection, plan['incident_id'], {
                'kind': 'rejected', 'plan_id': plan_id, 'version': version,
            })
            job_id = 'resolve:' + request_id
            job_document = self._resolution_again_job(
                request_id, prior_assessment_id, reviewer_feedback, plan_id, version,
                identity.investigation_id,
            )
            self._queue(connection, job_id, plan['incident_id'], 'resolve', job_document)
            queued = connection.execute(
                'SELECT incident_id, kind, document FROM jobs WHERE job_id=%s',
                (job_id,),
            ).fetchone()
            if queued is None or (queued['incident_id'], queued['kind'], queued['document']) != (
                plan['incident_id'], 'resolve', job_document,
            ):
                raise ConflictError('The resolution request ID already identifies different data')
            return identity, created

    @staticmethod
    def _resolution_again_job(request_id, assessment_id, feedback, plan_id, version, investigation_id):
        return {
            'request_id': request_id,
            'prior_assessment_id': assessment_id,
            'reviewer_feedback': feedback,
            'plan_id': plan_id,
            'plan_version': version,
            'investigation_id': investigation_id,
        }

    def _execution_error(self, connection, plan):
        policy = get_policy(plan.pipeline_type)
        if policy is None:
            return 'Unknown pipeline type'
        error = policy.plan_error(plan)
        if error:
            return error
        rows = connection.execute('SELECT document FROM events WHERE incident_id=%s', (plan.incident_id,)).fetchall()
        for row in rows:
            event = PipelineEvent.model_validate(row['document'])
            if event.pipeline_type != plan.pipeline_type:
                return 'The plan pipeline type does not match the incident'
            urgent = policy.urgent_reason(event)
            if urgent:
                return urgent
        return None

    def approve_plan(self, plan_id, version, reviewer_name, now=None):
        reviewer_name = reviewer_name.strip()
        if not reviewer_name or len(reviewer_name) > 120:
            raise ValueError('Reviewer name must contain 1 to 120 characters')
        now = utc_time(now)
        with self.store.transaction() as connection:
            plan = self._lock_plan_in_incident_order(connection, plan_id, version)
            existing = connection.execute('SELECT document FROM approvals WHERE plan_id=%s AND version=%s', (plan_id, version)).fetchone()
            if existing:
                return {'plan': plan, 'approval': existing['document']}
            latest = connection.execute('SELECT max(version) AS version FROM plans WHERE plan_id=%s', (plan_id,)).fetchone()['version']
            if latest != version:
                raise ConflictError('Only the latest stored version can be approved')
            if plan['status'] not in {'pending_approval', 'saved'}:
                raise ConflictError('The stored plan is not awaiting approval')
            parsed = RecoveryPlan.model_validate(plan)
            error = self._execution_error(connection, parsed)
            if error:
                raise ConflictError(error)
            approval = {'plan_id': plan_id, 'version': version, 'reviewer_name': reviewer_name, 'approved_at': now.isoformat(), 'expires_at': (now + timedelta(minutes=30)).isoformat(), 'target': plan['target']}
            connection.execute('INSERT INTO approvals (plan_id,version,document,approved_at,expires_at) VALUES (%s,%s,%s,%s,%s)', (plan_id, version, Jsonb(approval), now, now + timedelta(minutes=30)))
            connection.execute("UPDATE plans SET status='approved' WHERE plan_id=%s AND version=%s", (plan_id, version))
            self._queue(connection, f'execute:{plan_id}:{version}', plan['incident_id'], 'execute', {'plan_id': plan_id, 'version': version})
            self._activity(connection, plan['incident_id'], {'kind': 'approval', **approval})
            plan['status'] = 'approved'
            return {'plan': plan, 'approval': approval}

    def begin_operation(self, plan_id, version, operation_id, now=None):
        import json
        now = utc_time(now)
        operation_key = json.dumps([plan_id, version, operation_id], separators=(',', ':'))
        with self.store.transaction() as connection:
            plan = self._lock_plan_in_incident_order(connection, plan_id, version)
            existing = connection.execute('SELECT document FROM operations WHERE operation_key=%s', (operation_key,)).fetchone()
            if existing:
                return {'submit': False, 'operation': existing['document']}
            latest = connection.execute('SELECT max(version) AS version FROM plans WHERE plan_id=%s', (plan_id,)).fetchone()['version']
            if latest != version:
                raise ConflictError('The approved plan version is no longer current')
            if plan['status'] not in {'approved', 'executing'}:
                raise ConflictError('The stored plan is not approved for execution')
            approval = connection.execute('SELECT * FROM approvals WHERE plan_id=%s AND version=%s FOR UPDATE', (plan_id, version)).fetchone()
            if approval is None:
                raise ConflictError('The stored plan has no approval')
            if approval['used_at'] is None and approval['expires_at'] <= now:
                raise ConflictError('The unused approval has expired')
            parsed = RecoveryPlan.model_validate(plan)
            error = self._execution_error(connection, parsed)
            if error:
                raise ConflictError(error)
            selected = None
            for operation in parsed.operations:
                if operation.operation_id == operation_id:
                    selected = operation
                    break
                earlier_key = json.dumps([plan_id, version, operation.operation_id], separators=(',', ':'))
                earlier = connection.execute('SELECT status FROM operations WHERE operation_key=%s', (earlier_key,)).fetchone()
                if earlier is None or earlier['status'] != 'succeeded':
                    raise ConflictError('An earlier operation has not succeeded')
            if selected is None:
                raise ConflictError('The operation is not in the approved plan')
            resource_key = selected.resource_key()
            connection.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))', (resource_key,))
            lock = connection.execute('SELECT operation_key FROM resource_locks WHERE resource_key=%s', (resource_key,)).fetchone()
            if lock:
                raise ConflictError('The resource has an active or uncertain operation')
            if selected.kind == 'rerun_task':
                prior = connection.execute("SELECT operation_key FROM operations WHERE resource_key=%s AND kind='rerun_task' AND status IN ('submitted','unknown','succeeded') LIMIT 1", (resource_key,)).fetchone()
                if prior:
                    raise ConflictError('The task already has an approved recovery rerun')
            document = {'operation_key': operation_key, 'plan_id': plan_id, 'version': version, 'incident_id': plan['incident_id'], 'operation': selected.model_dump(mode='json'), 'status': 'submitted', 'submitted_at': now.isoformat(), 'result': None}
            connection.execute('INSERT INTO operations (operation_key,plan_id,version,incident_id,resource_key,kind,status,document) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)', (operation_key, plan_id, version, plan['incident_id'], resource_key, selected.kind, 'submitted', Jsonb(redact(document))))
            connection.execute('INSERT INTO resource_locks VALUES (%s,%s)', (resource_key, operation_key))
            connection.execute('UPDATE approvals SET used_at=COALESCE(used_at,%s) WHERE plan_id=%s AND version=%s', (now, plan_id, version))
            connection.execute("UPDATE plans SET status='executing' WHERE plan_id=%s AND version=%s", (plan_id, version))
            self._activity(connection, plan['incident_id'], {'kind': 'operation', **document})
            return {'submit': True, 'operation': redact(document)}

    def get_operation(self, operation_key):
        with self.store.transaction() as connection:
            row = connection.execute('SELECT document FROM operations WHERE operation_key=%s', (operation_key,)).fetchone()
            if row is None:
                raise KeyError(operation_key)
            return row['document']

    def finish_operation(self, operation_key, status, result):
        if status not in {'succeeded', 'failed', 'unknown'}:
            raise ValueError('Invalid operation result status')
        result = redact(result)
        with self.store.transaction() as connection:
            row = connection.execute('SELECT * FROM operations WHERE operation_key=%s FOR UPDATE', (operation_key,)).fetchone()
            if row is None:
                raise KeyError(operation_key)
            document = row['document']
            if row['status'] in {'succeeded', 'failed'}:
                if status != row['status'] or result != document['result']:
                    raise ConflictError('A known operation result cannot be replaced')
                return document
            document.update(status=status, result=result)
            connection.execute('UPDATE operations SET status=%s, document=%s WHERE operation_key=%s', (status, Jsonb(document), operation_key))
            if status != 'unknown':
                connection.execute('DELETE FROM resource_locks WHERE operation_key=%s', (operation_key,))
                if status == 'succeeded' and row['status'] in {'submitted', 'unknown'}:
                    connection.execute("""UPDATE plans SET status='executing' WHERE plan_id=%s AND version=%s AND status='needs_review'
                        AND NOT EXISTS (SELECT 1 FROM operations WHERE plan_id=%s AND version=%s AND status IN ('submitted','unknown'))""", (row['plan_id'], row['version'], row['plan_id'], row['version']))
            else:
                connection.execute("UPDATE incidents SET status='needs_review', updated_at=now() WHERE incident_id=%s", (row['incident_id'],))
                connection.execute("UPDATE plans SET status='needs_review' WHERE plan_id=%s AND version=%s", (row['plan_id'], row['version']))
            self._activity(connection, row['incident_id'], {'kind': 'operation_result', **document})
            return document

    def prior_recovery(self, target):
        with self.store.transaction() as connection:
            rows = connection.execute("SELECT document FROM operations WHERE resource_key=%s AND kind='rerun_task' ORDER BY created_at", (target.task_key(),)).fetchall()
            return [row['document'] for row in rows]

    def reserve_model_call(
        self,
        call_id,
        incident_id,
        agent,
        maximum_cost,
        now=None,
        *,
        investigation_id=None,
        request_limit=None,
    ):
        if maximum_cost is None:
            raise BudgetExceeded('Model pricing is missing')
        maximum_cost = Decimal(str(maximum_cost))
        if not maximum_cost.is_finite() or maximum_cost < 0:
            raise BudgetExceeded('Maximum model cost must be nonnegative and known')
        if maximum_cost.as_tuple().exponent < -8:
            raise ValueError('Model cost supports at most eight decimal places')
        if not call_id or not incident_id or agent not in {'triage', 'resolve'}:
            raise ValueError('A call ID, incident ID, and known agent are required')
        now = utc_time(now)
        day = now.date()
        with self.store.transaction() as connection:
            connection.execute('SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))', ('model:' + call_id,))
            existing = connection.execute('SELECT * FROM model_calls WHERE call_id=%s', (call_id,)).fetchone()
            if existing:
                if (existing['incident_id'], existing['agent'], existing['maximum_cost'], existing['investigation_id']) != (incident_id, agent, maximum_cost, investigation_id):
                    raise ConflictError('The model call ID already has a different reservation')
                return {**existing['document'], 'new_reservation': False}
            if investigation_id is not None:
                if request_limit is None:
                    raise ValueError('Investigation calls require a request limit')
                investigation = connection.execute(
                    'SELECT incident_id, agent FROM investigations WHERE investigation_id=%s FOR UPDATE',
                    (investigation_id,),
                ).fetchone()
                if investigation is None or (investigation['incident_id'], investigation['agent']) != (incident_id, agent):
                    raise ValueError('Model call does not match its investigation')
                request = InvestigationStore._reserve_model_request_on(
                    connection,
                    investigation_id=investigation_id,
                    call_id=call_id,
                    request_limit=request_limit,
                )
                if not request['new_request']:
                    raise ConflictError('The model request ID already belongs to another call')
            connection.execute('INSERT INTO budget_days (day) VALUES (%s) ON CONFLICT DO NOTHING', (day,))
            budget = connection.execute('SELECT committed FROM budget_days WHERE day=%s FOR UPDATE', (day,)).fetchone()
            if budget['committed'] + maximum_cost > self.daily_budget:
                raise BudgetExceeded('The shared UTC daily model budget is exhausted')
            requested_at = now.isoformat()
            document = {'call_id': call_id, 'day': day.isoformat(), 'requested_at': requested_at, 'incident_id': incident_id, 'investigation_id': investigation_id, 'agent': agent, 'maximum_cost': str(maximum_cost), 'actual_cost': None, 'status': 'reserved', 'usage': None}
            connection.execute('INSERT INTO model_calls (call_id,day,requested_at,incident_id,agent,investigation_id,maximum_cost,document) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)', (call_id, day, now, incident_id, agent, investigation_id, maximum_cost, Jsonb(document)))
            connection.execute('UPDATE budget_days SET committed=committed+%s WHERE day=%s', (maximum_cost, day))
            return {**document, 'new_reservation': True}

    def settle_model_call(self, call_id, actual_cost=None, usage=None):
        if actual_cost is not None:
            actual_cost = Decimal(str(actual_cost))
            if not actual_cost.is_finite() or actual_cost < 0:
                raise ValueError('Actual cost must be a known nonnegative amount')
            if actual_cost.as_tuple().exponent < -8:
                raise ValueError('Model cost supports at most eight decimal places')
        with self.store.transaction() as connection:
            row = connection.execute('SELECT * FROM model_calls WHERE call_id=%s FOR UPDATE', (call_id,)).fetchone()
            if row is None:
                raise KeyError(call_id)
            document = row['document']
            if row['actual_cost'] is not None:
                if actual_cost is not None and actual_cost != row['actual_cost']:
                    raise ConflictError('The known model charge cannot be replaced')
                return document
            document.update(status='unknown' if actual_cost is None else 'settled', actual_cost=None if actual_cost is None else str(actual_cost), usage=redact(usage))
            if actual_cost is not None:
                difference = actual_cost - row['maximum_cost']
                connection.execute('UPDATE budget_days SET committed=committed+%s WHERE day=%s', (difference, row['day']))
            connection.execute('UPDATE model_calls SET actual_cost=%s, document=%s WHERE call_id=%s', (actual_cost, Jsonb(document), call_id))
            return document

    def model_budget(self, now=None):
        day = utc_time(now).date()
        with self.store.transaction() as connection:
            row = connection.execute('SELECT committed FROM budget_days WHERE day=%s', (day,)).fetchone()
            committed = row['committed'] if row else Decimal('0')
            return {'day': day.isoformat(), 'limit': self.daily_budget, 'committed': committed, 'available': max(Decimal('0'), self.daily_budget - committed)}

    def reserve_agent_step(self, incident_id, agent, kind='start', *, model_limit=RESOLUTION_REQUEST_LIMIT, tool_limit=RESOLUTION_READ_LIMIT, timeout=120, now=None):
        if not incident_id or agent not in {'triage', 'resolve'}:
            raise ValueError('An incident ID and a known agent are required')
        if kind not in {'start', 'model', 'tool'}:
            raise ValueError('Unknown agent step')
        if min(model_limit, tool_limit, timeout) <= 0:
            raise ValueError('Investigation limits must be positive')
        supplied_now = now
        now = utc_time(supplied_now)
        with self.store.transaction() as connection:
            connection.execute('INSERT INTO agent_limits (incident_id,agent,started_at) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING', (incident_id, agent, now))
            row = connection.execute('SELECT * FROM agent_limits WHERE incident_id=%s AND agent=%s FOR UPDATE', (incident_id, agent)).fetchone()
            now = utc_time(supplied_now)
            if now < row['started_at'] or (now - row['started_at']).total_seconds() >= timeout:
                raise BudgetExceeded('The persistent investigation time limit is exhausted')
            if kind == 'model':
                if row['model_requests'] >= model_limit:
                    raise BudgetExceeded('The persistent model request limit is exhausted')
                row['model_requests'] += 1
            if kind == 'tool':
                if row['tool_calls'] >= tool_limit:
                    raise BudgetExceeded('The persistent evidence tool limit is exhausted')
                row['tool_calls'] += 1
            connection.execute('UPDATE agent_limits SET model_requests=%s, tool_calls=%s WHERE incident_id=%s AND agent=%s', (row['model_requests'], row['tool_calls'], incident_id, agent))
            return row

    def agent_usage(self, incident_id, agent):
        with self.store.transaction() as connection:
            return connection.execute('SELECT * FROM agent_limits WHERE incident_id=%s AND agent=%s', (incident_id, agent)).fetchone()

    def model_calls(self, incident_id, agent=None):
        with self.store.transaction() as connection:
            rows = connection.execute('SELECT document FROM model_calls WHERE incident_id=%s AND (%s::text IS NULL OR agent=%s) ORDER BY call_id', (incident_id, agent, agent)).fetchall()
            return [row['document'] for row in rows]

    def queue_job(self, job_id, incident_id, kind, document):
        if kind not in {'investigate', 'execute', 'check_event', 'verify'}:
            raise ValueError('Invalid job kind')
        with self.store.transaction() as connection:
            self._queue(connection, job_id, incident_id, kind, redact(document))

    def defer_job(self, job_id, worker_id, delivery_attempts, delay_seconds=30, now=None):
        if delay_seconds < 1:
            raise ValueError('A positive delay is required')
        now = utc_time(now)
        with self.store.transaction() as connection:
            row = connection.execute("""UPDATE jobs SET lease_until=%s
                WHERE job_id=%s AND worker_id=%s AND delivery_attempts=%s
                AND status='processing' RETURNING *""", (now + timedelta(seconds=delay_seconds), job_id, worker_id, delivery_attempts)).fetchone()
            if row is None:
                raise ConflictError('The job claim is no longer current')
            return row

    def operation_guard(self, resource_keys):
        from contextlib import contextmanager
        import psycopg

        @contextmanager
        def guard():
            # Separate session locks cover live checks and the committed intent transaction.
            with psycopg.connect(self.store.database_url, autocommit=True) as connection:
                for key in sorted(set(resource_keys)):
                    connection.execute('SELECT pg_advisory_lock(hashtextextended(%s, 0))', ('execution:' + key,))
                try:
                    yield
                finally:
                    for key in sorted(set(resource_keys), reverse=True):
                        connection.execute('SELECT pg_advisory_unlock(hashtextextended(%s, 0))', ('execution:' + key,))
        return guard()
