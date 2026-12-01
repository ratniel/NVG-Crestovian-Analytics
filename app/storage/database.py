from contextlib import contextmanager
import re

import psycopg
from psycopg.rows import dict_row
from psycopg import sql


class Store:
    def __init__(self, database_url: str, schema: str = 'pipeline_app'):
        if not re.fullmatch(r'[a-z][a-z0-9_]{0,62}', schema):
            raise ValueError('Invalid application schema name')
        self.database_url = database_url
        self.schema = schema

    @contextmanager
    def transaction(self):
        with psycopg.connect(self.database_url, row_factory=dict_row) as connection:
            connection.execute(sql.SQL('SET LOCAL search_path TO {}').format(sql.Identifier(self.schema)))
            yield connection

    def initialize(self):
        with psycopg.connect(self.database_url) as connection:
            connection.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', (self.schema,))
            connection.execute(sql.SQL('CREATE SCHEMA IF NOT EXISTS {}').format(sql.Identifier(self.schema)))
            connection.execute(sql.SQL('SET LOCAL search_path TO {}').format(sql.Identifier(self.schema)))
            connection.execute('''
                CREATE TABLE IF NOT EXISTS incidents (
                    incident_id text PRIMARY KEY,
                    target_key text NOT NULL UNIQUE,
                    status text NOT NULL,
                    document jsonb NOT NULL,
                    updated_at timestamptz NOT NULL DEFAULT now()
                );
                CREATE TABLE IF NOT EXISTS events (
                    event_id text PRIMARY KEY,
                    incident_id text NOT NULL REFERENCES incidents,
                    document jsonb NOT NULL,
                    source_document jsonb NOT NULL,
                    captured_at timestamptz NOT NULL DEFAULT now()
                );
                CREATE TABLE IF NOT EXISTS activity (
                    activity_id bigserial PRIMARY KEY,
                    incident_id text NOT NULL REFERENCES incidents,
                    document jsonb NOT NULL,
                    created_at timestamptz NOT NULL DEFAULT now()
                );
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id text PRIMARY KEY,
                    incident_id text NOT NULL REFERENCES incidents,
                    kind text NOT NULL,
                    document jsonb NOT NULL,
                    status text NOT NULL DEFAULT 'queued',
                    worker_id text,
                    lease_until timestamptz,
                    delivery_attempts integer NOT NULL DEFAULT 0,
                    created_at timestamptz NOT NULL DEFAULT now()
                );
                CREATE TABLE IF NOT EXISTS plans (
                    plan_id text NOT NULL,
                    version integer NOT NULL,
                    incident_id text NOT NULL REFERENCES incidents,
                    status text NOT NULL,
                    document jsonb NOT NULL,
                    PRIMARY KEY (plan_id, version)
                );
                CREATE TABLE IF NOT EXISTS approvals (
                    plan_id text NOT NULL,
                    version integer NOT NULL,
                    document jsonb NOT NULL,
                    approved_at timestamptz NOT NULL,
                    expires_at timestamptz NOT NULL,
                    used_at timestamptz,
                    PRIMARY KEY (plan_id, version),
                    FOREIGN KEY (plan_id, version) REFERENCES plans
                );
                CREATE TABLE IF NOT EXISTS operations (
                    operation_key text PRIMARY KEY,
                    plan_id text NOT NULL,
                    version integer NOT NULL,
                    incident_id text NOT NULL REFERENCES incidents,
                    resource_key text NOT NULL,
                    kind text NOT NULL,
                    status text NOT NULL,
                    document jsonb NOT NULL,
                    created_at timestamptz NOT NULL DEFAULT now(),
                    FOREIGN KEY (plan_id, version) REFERENCES plans
                );
                CREATE TABLE IF NOT EXISTS resource_locks (
                    resource_key text PRIMARY KEY,
                    operation_key text NOT NULL REFERENCES operations
                );
                CREATE TABLE IF NOT EXISTS budget_days (
                    day date PRIMARY KEY,
                    committed numeric(18, 8) NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS model_calls (
                    call_id text PRIMARY KEY,
                    day date NOT NULL REFERENCES budget_days,
                    requested_at timestamptz,
                    incident_id text NOT NULL,
                    agent text NOT NULL,
                    investigation_id text,
                    maximum_cost numeric(18, 8) NOT NULL,
                    actual_cost numeric(18, 8),
                    document jsonb NOT NULL
                );
                ALTER TABLE model_calls ADD COLUMN IF NOT EXISTS requested_at timestamptz;
                ALTER TABLE model_calls ADD COLUMN IF NOT EXISTS investigation_id text;
                CREATE INDEX IF NOT EXISTS jobs_claim ON jobs (status, lease_until);
                CREATE TABLE IF NOT EXISTS agent_limits (
                    incident_id text NOT NULL,
                    agent text NOT NULL,
                    started_at timestamptz NOT NULL,
                    model_requests integer NOT NULL DEFAULT 0,
                    tool_calls integer NOT NULL DEFAULT 0,
                    PRIMARY KEY (incident_id, agent)
                );
                CREATE TABLE IF NOT EXISTS investigations (
                    investigation_id text PRIMARY KEY,
                    incident_id text NOT NULL REFERENCES incidents,
                    agent text NOT NULL,
                    request_id text,
                    reviewer_feedback text,
                    prior_assessment_id text,
                    source_plan_id text,
                    source_plan_version integer,
                    status text NOT NULL DEFAULT 'active',
                    model_requests integer NOT NULL DEFAULT 0,
                    evidence_reads integer NOT NULL DEFAULT 0,
                    created_at timestamptz NOT NULL DEFAULT now(),
                    UNIQUE (incident_id, request_id)
                );
                ALTER TABLE investigations ADD COLUMN IF NOT EXISTS reviewer_feedback text;
                ALTER TABLE investigations ADD COLUMN IF NOT EXISTS prior_assessment_id text;
                ALTER TABLE investigations ADD COLUMN IF NOT EXISTS source_plan_id text;
                ALTER TABLE investigations ADD COLUMN IF NOT EXISTS source_plan_version integer;
                ALTER TABLE investigations ADD COLUMN IF NOT EXISTS evidence_reads integer NOT NULL DEFAULT 0;
                CREATE TABLE IF NOT EXISTS investigation_model_requests (
                    investigation_id text NOT NULL REFERENCES investigations,
                    call_id text NOT NULL,
                    request_number integer NOT NULL,
                    created_at timestamptz NOT NULL DEFAULT now(),
                    PRIMARY KEY (investigation_id, call_id),
                    UNIQUE (investigation_id, request_number)
                );
                CREATE TABLE IF NOT EXISTS investigation_evidence_reads (
                    investigation_id text NOT NULL REFERENCES investigations,
                    read_id text NOT NULL,
                    read_number integer NOT NULL,
                    created_at timestamptz NOT NULL DEFAULT now(),
                    PRIMARY KEY (investigation_id, read_id),
                    UNIQUE (investigation_id, read_number)
                );
                CREATE TABLE IF NOT EXISTS investigation_evidence (
                    investigation_id text NOT NULL REFERENCES investigations,
                    reference text NOT NULL,
                    document jsonb NOT NULL,
                    created_at timestamptz NOT NULL DEFAULT now(),
                    PRIMARY KEY (investigation_id, reference)
                );
                CREATE TABLE IF NOT EXISTS assessments (
                    assessment_id text PRIMARY KEY,
                    incident_id text NOT NULL REFERENCES incidents,
                    investigation_id text NOT NULL REFERENCES investigations,
                    call_id text,
                    status text NOT NULL,
                    document jsonb NOT NULL,
                    created_at timestamptz NOT NULL DEFAULT now()
                );
                CREATE TABLE IF NOT EXISTS plan_assessments (
                    plan_id text NOT NULL,
                    version integer NOT NULL,
                    incident_id text NOT NULL REFERENCES incidents,
                    investigation_id text NOT NULL REFERENCES investigations,
                    assessment_id text NOT NULL UNIQUE REFERENCES assessments,
                    created_at timestamptz NOT NULL DEFAULT now(),
                    PRIMARY KEY (plan_id, version),
                    FOREIGN KEY (plan_id, version) REFERENCES plans
                );
                CREATE INDEX IF NOT EXISTS events_incident ON events (incident_id);
                CREATE INDEX IF NOT EXISTS operations_resource ON operations (resource_key, kind);
                CREATE INDEX IF NOT EXISTS assessments_investigation ON assessments (investigation_id, created_at);
            ''')

    def drop_schema(self):
        if not self.schema.startswith('test_'):
            raise ValueError('Only test schemas can be dropped')
        with psycopg.connect(self.database_url) as connection:
            connection.execute(sql.SQL('DROP SCHEMA IF EXISTS {} CASCADE').format(sql.Identifier(self.schema)))
