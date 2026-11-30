from uuid import uuid4

import pytest

from app.domain.errors import RequestLimitExceeded
from app.storage.database import Store
from app.storage.investigations import InvestigationStore


@pytest.fixture
def investigation_store():
    store = Store(
        "postgresql://airflow:airflow@localhost:5432/airflow",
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
    assert investigation_store.reserve_model_request(
        investigation_id=triage.investigation_id, call_id="call-1", request_limit=3
    ) == {"request_number": 1, "remaining": 2, "new_request": True}
    assert investigation_store.reserve_evidence_read(
        investigation_id=triage.investigation_id, read_id="read-1", read_limit=2
    ) == {"read_number": 1, "remaining": 1, "new_read": True}
    assert investigation_store.reserve_model_request(
        investigation_id=triage.investigation_id, call_id="call-1", request_limit=3
    )["new_request"] is False
    for call_id in ("call-2", "call-3"):
        investigation_store.reserve_model_request(
            investigation_id=triage.investigation_id, call_id=call_id, request_limit=3
        )
    with pytest.raises(RequestLimitExceeded):
        investigation_store.reserve_model_request(
            investigation_id=triage.investigation_id, call_id="call-4", request_limit=3
        )
    investigation_store.reserve_evidence_read(
        investigation_id=triage.investigation_id, read_id="read-2", read_limit=2
    )
    with pytest.raises(RequestLimitExceeded):
        investigation_store.reserve_evidence_read(
            investigation_id=triage.investigation_id, read_id="read-3", read_limit=2
        )

    resolution, created = investigation_store.create_or_get(
        incident_id="incident", agent="resolve", request_id="resolve-again-2"
    )
    assert created is True
    assert resolution.investigation_id != triage.investigation_id
    assert investigation_store.reserve_model_request(
        investigation_id=resolution.investigation_id, call_id="resolve-call-1", request_limit=5
    )["remaining"] == 4
    assert investigation_store.reserve_evidence_read(
        investigation_id=resolution.investigation_id, read_id="resolve-read-1", read_limit=4
    )["remaining"] == 3


def test_triage_assessment_is_saved_before_idempotent_resolution_dispatch(investigation_store):
    triage, _ = investigation_store.create_or_get(
        incident_id="incident", agent="triage", request_id="triage-event"
    )
    assessment = {"assessment_id": "assessment-1", "action": "escalate"}
    assert investigation_store.save_triage_and_queue_resolution(
        incident_id="incident",
        investigation_id=triage.investigation_id,
        assessment_id="assessment-1",
        call_id="call-1",
        assessment=assessment,
        request_id="resolution-job-1",
        question="Why did the selected task fail?",
    ) is True
    assert investigation_store.save_triage_and_queue_resolution(
        incident_id="incident",
        investigation_id=triage.investigation_id,
        assessment_id="assessment-1",
        call_id="call-1",
        assessment=assessment,
        request_id="resolution-job-1",
        question="Why did the selected task fail?",
    ) is False
    with investigation_store.store.transaction() as connection:
        assert connection.execute(
            "SELECT document FROM assessments WHERE assessment_id='assessment-1'"
        ).fetchone()["document"] == assessment
        assert connection.execute("SELECT count(*) AS count FROM jobs").fetchone()["count"] == 1
