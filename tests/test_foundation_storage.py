import os
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from uuid import uuid4

import pytest
from psycopg.types.json import Jsonb

from app.domain.errors import RequestLimitExceeded
from app.storage.database import Store
from app.storage.investigations import InvestigationStore
from app.storage.worker import BudgetExceeded, Worker
from app.storage.worker import ConflictError


@pytest.fixture
def investigation_store():
    store = Store(
        os.getenv("TEST_DATABASE_URL", "postgresql://airflow:airflow@localhost:5432/airflow"),
        schema="test_foundation_" + uuid4().hex,
    )
    store.initialize()
    with store.transaction() as connection:
        connection.execute(
            "INSERT INTO incidents (incident_id, target_key, status, document) VALUES ('incident', 'target', 'open', '{}')"
        )
    yield InvestigationStore(store)
    store.drop_schema()


def test_investigation_request_allowance_is_idempotent_and_scoped(investigation_store):
    triage, created = investigation_store.create_or_get(
        incident_id="incident", agent="triage", request_id="triage-event"
    )
    assert created is True
    worker = Worker(investigation_store.store)
    first = worker.reserve_model_call(
        "call-1", "incident", "triage", 0,
        investigation_id=triage.investigation_id, request_limit=3,
    )
    assert first["new_reservation"] is True
    assert investigation_store.reserve_evidence_read(
        investigation_id=triage.investigation_id, read_id="read-1", read_limit=2
    ) == {"read_number": 1, "remaining": 1, "new_read": True}
    assert worker.reserve_model_call(
        "call-1", "incident", "triage", 0,
        investigation_id=triage.investigation_id, request_limit=3,
    )["new_reservation"] is False
    for call_id in ("call-2", "call-3"):
        worker.reserve_model_call(
            call_id, "incident", "triage", 0,
            investigation_id=triage.investigation_id, request_limit=3,
        )
    with pytest.raises(RequestLimitExceeded):
        worker.reserve_model_call(
            "call-4", "incident", "triage", 0,
            investigation_id=triage.investigation_id, request_limit=3,
        )
    investigation_store.reserve_evidence_read(
        investigation_id=triage.investigation_id, read_id="read-2", read_limit=2
    )
    with pytest.raises(RequestLimitExceeded):
        investigation_store.reserve_evidence_read(
            investigation_id=triage.investigation_id, read_id="read-3", read_limit=2
        )

    resolution, created = investigation_store.create_or_get(
        incident_id="incident", agent="resolve", request_id="resolve-request-1"
    )
    assert created is True
    assert resolution.investigation_id != triage.investigation_id
    resolution_call = worker.reserve_model_call(
        "resolve-call-1", "incident", "resolve", 0,
        investigation_id=resolution.investigation_id, request_limit=5,
    )
    assert resolution_call["new_reservation"] is True
    assert investigation_store.request_count(resolution.investigation_id) == 1
    assert investigation_store.reserve_evidence_read(
        investigation_id=resolution.investigation_id, read_id="resolve-read-1", read_limit=4
    )["remaining"] == 3
    investigation_store.save_assessment(
        incident_id="incident",
        investigation_id=resolution.investigation_id,
        assessment_id="resolve-assessment-1",
        document={"action": "escalate"},
    )
    next_resolution, created = investigation_store.create_resolution_again(
        incident_id="incident",
        request_id="resolve-request-2",
        prior_assessment_id="resolve-assessment-1",
        reviewer_feedback="Check the latest task state.",
    )
    assert created is True
    assert next_resolution.investigation_id != resolution.investigation_id
    repeated, created = investigation_store.create_resolution_again(
        incident_id="incident",
        request_id="resolve-request-2",
        prior_assessment_id="resolve-assessment-1",
        reviewer_feedback="Check the latest task state.",
    )
    assert created is False
    assert repeated.investigation_id == next_resolution.investigation_id


def test_triage_assessment_is_saved_before_idempotent_resolution_dispatch(investigation_store):
    triage, _ = investigation_store.create_or_get(
        incident_id="incident", agent="triage", request_id="triage-event"
    )
    assessment = {"assessment_id": "assessment-1", "action": "escalate"}
    assert investigation_store.save_triage_and_queue_resolution(
        incident_id="incident",
        investigation_id=triage.investigation_id,
        assessment_id="assessment-1",
        call_id=None,
        assessment=assessment,
        request_id="resolution-job-1",
        question="Why did the selected task fail?",
    ) is True
    assert investigation_store.save_triage_and_queue_resolution(
        incident_id="incident",
        investigation_id=triage.investigation_id,
        assessment_id="assessment-1",
        call_id=None,
        assessment=assessment,
        request_id="resolution-job-1",
        question="Why did the selected task fail?",
    ) is False
    with investigation_store.store.transaction() as connection:
        assert connection.execute(
            "SELECT document FROM assessments WHERE assessment_id='assessment-1'"
        ).fetchone()["document"] == assessment
        assert connection.execute("SELECT count(*) AS count FROM jobs").fetchone()["count"] == 1


def test_model_call_and_daily_budget_reservations_share_one_transaction(investigation_store):
    identity, _ = investigation_store.create_or_get(
        incident_id="incident", agent="triage", request_id="triage-event"
    )
    worker = Worker(investigation_store.store, daily_budget="0.50")
    first = worker.reserve_model_call(
        "call-1",
        "incident",
        "triage",
        "0.40",
        investigation_id=identity.investigation_id,
        request_limit=3,
    )
    assert first["new_reservation"] is True
    assert investigation_store.request_count(identity.investigation_id) == 1
    assert worker.model_budget()["available"] == Decimal("0.10")

    with pytest.raises(BudgetExceeded):
        worker.reserve_model_call(
            "call-2",
            "incident",
            "triage",
            "0.20",
            investigation_id=identity.investigation_id,
            request_limit=3,
        )
    assert investigation_store.request_count(identity.investigation_id) == 1


def test_reject_plan_and_queue_resolution_is_atomic_and_idempotent(investigation_store):
    resolver, _ = investigation_store.create_or_get(
        incident_id="incident", agent="resolve", request_id="resolve-request"
    )
    investigation_store.save_assessment(
        incident_id="incident",
        investigation_id=resolver.investigation_id,
        assessment_id="resolve-assessment",
        document={"action": "retry"},
    )
    with investigation_store.store.transaction() as connection:
        connection.execute(
            "INSERT INTO plans (plan_id, version, incident_id, status, document) VALUES ('plan-1', 1, 'incident', 'pending_approval', %s)",
            (Jsonb({"plan_id": "plan-1", "version": 1, "incident_id": "incident"}),),
        )
    worker = Worker(investigation_store.store)
    def confirm_again():
        return worker.reject_plan_and_queue_resolution(
            plan_id="plan-1",
            version=1,
            request_id="resolve-again-request",
            prior_assessment_id="resolve-assessment",
            reviewer_feedback="Refresh the task state.",
        )

    with ThreadPoolExecutor(max_workers=4) as executor:
        results = list(executor.map(lambda _index: confirm_again(), range(4)))
    identities = [identity for identity, _created in results]
    assert sum(created for _identity, created in results) == 1
    assert len({identity.investigation_id for identity in identities}) == 1
    first = identities[0]
    assert first.incident_id == "incident"
    repeated, created = worker.reject_plan_and_queue_resolution(
        plan_id="plan-1",
        version=1,
        request_id="resolve-again-request",
        prior_assessment_id="resolve-assessment",
        reviewer_feedback="Refresh the task state.",
    )
    assert created is False
    assert repeated.investigation_id == first.investigation_id
    with investigation_store.store.transaction() as connection:
        assert connection.execute(
            "SELECT status FROM plans WHERE plan_id='plan-1' AND version=1"
        ).fetchone()["status"] == "rejected"
        assert connection.execute("SELECT count(*) AS count FROM jobs").fetchone()["count"] == 1

    with investigation_store.store.transaction() as connection:
        connection.execute(
            "INSERT INTO plans (plan_id, version, incident_id, status, document) VALUES ('plan-2', 1, 'incident', 'approved', %s)",
            (Jsonb({"plan_id": "plan-2", "version": 1, "incident_id": "incident"}),),
        )
        connection.execute(
            "INSERT INTO approvals (plan_id, version, document, approved_at, expires_at) VALUES ('plan-2', 1, %s, now(), now() + interval '1 hour')",
            (Jsonb({}),),
        )
    with pytest.raises(ConflictError, match="approved"):
        worker.reject_plan_and_queue_resolution(
            plan_id="plan-2",
            version=1,
            request_id="approved-plan-request",
            prior_assessment_id="resolve-assessment",
        )

    with investigation_store.store.transaction() as connection:
        connection.execute(
            "INSERT INTO plans (plan_id, version, incident_id, status, document) VALUES ('plan-3', 1, 'incident', 'pending_approval', %s), ('plan-3', 2, 'incident', 'pending_approval', %s)",
            (
                Jsonb({"plan_id": "plan-3", "version": 1, "incident_id": "incident"}),
                Jsonb({"plan_id": "plan-3", "version": 2, "incident_id": "incident"}),
            ),
        )
    with pytest.raises(ConflictError, match="no longer current"):
        worker.reject_plan_and_queue_resolution(
            plan_id="plan-3",
            version=1,
            request_id="stale-plan-request",
            prior_assessment_id="resolve-assessment",
        )


def test_plan_creation_links_only_matching_resolution_assessment_atomically(investigation_store):
    from app.domain.models import ActionTarget, RecoveryPlan

    identity, _ = investigation_store.create_or_get(
        incident_id="incident", agent="resolve", request_id="plan-request"
    )
    target = ActionTarget(
        airflow_instance="local", dag_id="web_analytics", run_id="run-1",
        task_id="load", observed_try_number=1,
    )
    with investigation_store.store.transaction() as connection:
        connection.execute("UPDATE incidents SET target_key=%s WHERE incident_id='incident'", (target.task_key(),))
    document = {
        "identity": {"assessment_id": "assessment-plan", "incident_id": "incident", "investigation_id": identity.investigation_id},
        "target": target.model_dump(mode="json"), "action": "retry",
    }
    investigation_store.save_assessment(
        incident_id="incident", investigation_id=identity.investigation_id,
        assessment_id="assessment-plan", document=document,
    )
    plan = RecoveryPlan(
        plan_id="linked-plan", version=1, incident_id="incident", target=target,
        executable=True, reasoning="The source recovered.", recovery_basis="upstream_recovered",
        operations=[],
    )
    worker = Worker(investigation_store.store)
    worker.create_plan_with_assessment(plan, "assessment-plan")
    with investigation_store.store.transaction() as connection:
        link = connection.execute(
            "SELECT incident_id, investigation_id, assessment_id FROM plan_assessments WHERE plan_id='linked-plan' AND version=1"
        ).fetchone()
    assert link == {
        "incident_id": "incident", "investigation_id": identity.investigation_id,
        "assessment_id": "assessment-plan",
    }
    version_two_document = {
        **document,
        "identity": {
            "assessment_id": "assessment-plan-v2",
            "incident_id": "incident",
            "investigation_id": identity.investigation_id,
        },
    }
    investigation_store.save_assessment(
        incident_id="incident", investigation_id=identity.investigation_id,
        assessment_id="assessment-plan-v2", document=version_two_document,
    )
    worker.create_plan_with_assessment(plan.model_copy(update={"version": 2}), "assessment-plan-v2")
    first_plan = worker.get_plan("linked-plan", 1)
    assert first_plan["assessment_id"] == "assessment-plan"
    assert first_plan["operations"] == []
    assert first_plan["verification"] == {"status": "unknown", "observations": None}
    assert worker.get_plan("linked-plan", 2)["assessment_id"] == "assessment-plan-v2"
    with pytest.raises(ConflictError, match="resolution assessment"):
        worker.create_plan_with_assessment(plan.model_copy(update={"version": 2}), "missing")
    triage, _ = investigation_store.create_or_get(
        incident_id="incident", agent="triage", request_id="triage-plan-request"
    )
    investigation_store.save_assessment(
        incident_id="incident", investigation_id=triage.investigation_id,
        assessment_id="triage-assessment",
        document={
            "identity": {
                "assessment_id": "triage-assessment", "incident_id": "incident",
                "investigation_id": triage.investigation_id,
            },
            "target": target.model_dump(mode="json"),
        },
    )
    with pytest.raises(ConflictError, match="resolution assessment"):
        worker.create_plan_with_assessment(plan.model_copy(update={"version": 2}), "triage-assessment")


def test_incident_summaries_are_bounded_and_include_latest_plan(investigation_store):
    identity, _ = investigation_store.create_or_get(
        incident_id="incident", agent="resolve", request_id="summary-request"
    )
    investigation_store.save_assessment(
        incident_id="incident", investigation_id=identity.investigation_id,
        assessment_id="summary-assessment",
        document={
            "identity": {
                "assessment_id": "summary-assessment", "incident_id": "incident",
                "investigation_id": identity.investigation_id,
            },
            "target": {"task_id": "summary-task"},
        },
    )
    with investigation_store.store.transaction() as connection:
        connection.execute(
            "INSERT INTO plans (plan_id, version, incident_id, status, document) VALUES ('summary-plan', 1, 'incident', 'pending_approval', %s)",
            (Jsonb({"plan_id": "summary-plan", "version": 1, "incident_id": "incident"}),),
        )
        connection.execute(
            "INSERT INTO plans (plan_id, version, incident_id, status, document) VALUES ('newer-summary-plan', 1, 'incident', 'needs_review', %s)",
            (Jsonb({"plan_id": "newer-summary-plan", "version": 1, "incident_id": "incident"}),),
        )
        connection.execute(
            "INSERT INTO plan_assessments (plan_id, version, incident_id, investigation_id, assessment_id) VALUES ('newer-summary-plan', 1, 'incident', %s, 'summary-assessment')",
            (identity.investigation_id,),
        )
        connection.execute(
            "INSERT INTO activity (incident_id, document) VALUES ('incident', %s), ('incident', %s)",
            (
                Jsonb({"kind": "plan", "plan_id": "summary-plan", "version": 1}),
                Jsonb({"kind": "plan", "plan_id": "newer-summary-plan", "version": 1}),
            ),
        )
        connection.execute(
            "INSERT INTO events (event_id, incident_id, document, source_document) VALUES ('summary-event', 'incident', %s, %s)",
            (Jsonb({"event_id": "summary-event"}), Jsonb({"event_id": "summary-event"})),
        )
    summary = Worker(investigation_store.store).list_incident_summaries(limit=1)[0]
    assert summary["incident_id"] == "incident"
    assert summary["selected_plan"]["plan_id"] == "newer-summary-plan"
    assert summary["selected_plan"]["status"] == "needs_review"
    assert summary["selected_plan"]["assessment_id"] == "summary-assessment"
    assert summary["latest_event"]["event_id"] == "summary-event"
    assert "activity" not in summary and "operations" not in summary
