from __future__ import annotations

from uuid import uuid4

from psycopg.types.json import Jsonb

from app.agents.context import EvidenceItem, InvestigationIdentity
from app.config import evidence_read_limit_for, request_limit_for
from app.domain.errors import IdempotencyConflict, RequestLimitExceeded


class InvestigationStore:
    """Persist investigation identities, requests, evidence, and assessments."""

    def __init__(self, store):
        self.store = store

    def create_or_get(
        self,
        *,
        incident_id: str,
        agent: str,
        request_id: str | None = None,
        investigation_id: str | None = None,
    ) -> tuple[InvestigationIdentity, bool]:
        if not incident_id or agent not in {"triage", "resolve"}:
            raise ValueError("Incident and agent are required")
        if request_id == "":
            raise ValueError("Request ID cannot be empty")
        candidate_id = investigation_id or uuid4().hex
        with self.store.transaction() as connection:
            if request_id is not None:
                existing = connection.execute(
                    "SELECT * FROM investigations WHERE incident_id=%s AND request_id=%s FOR UPDATE",
                    (incident_id, request_id),
                ).fetchone()
                if existing:
                    if existing["agent"] != agent:
                        raise IdempotencyConflict("Request ID is already used by another agent")
                    return self.identity_from_row(existing), False
            row = connection.execute(
                """
                INSERT INTO investigations (investigation_id, incident_id, agent, request_id)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (incident_id, request_id) DO NOTHING
                RETURNING *
                """,
                (candidate_id, incident_id, agent, request_id),
            ).fetchone()
            if row:
                return self.identity_from_row(row), True
            existing = connection.execute(
                "SELECT * FROM investigations WHERE incident_id=%s AND request_id=%s",
                (incident_id, request_id),
            ).fetchone()
            if existing is None or existing["agent"] != agent:
                raise IdempotencyConflict("Investigation request conflicts with stored data")
            return self.identity_from_row(existing), False

    @staticmethod
    def _reserve_model_request_on(connection, *, investigation_id: str, call_id: str, request_limit: int) -> dict:
        investigation = connection.execute(
            "SELECT * FROM investigations WHERE investigation_id=%s FOR UPDATE",
            (investigation_id,),
        ).fetchone()
        if investigation is None:
            raise KeyError(investigation_id)
        expected_limit = request_limit_for(investigation["agent"])
        if request_limit != expected_limit:
            raise ValueError("Request limit does not match the agent policy")
        prior = connection.execute(
            "SELECT request_number FROM investigation_model_requests WHERE investigation_id=%s AND call_id=%s",
            (investigation_id, call_id),
        ).fetchone()
        if prior:
            count = investigation["model_requests"]
            return {
                "request_number": prior["request_number"],
                "remaining": max(0, request_limit - count),
                "new_request": False,
            }
        count = investigation["model_requests"]
        if count >= request_limit:
            raise RequestLimitExceeded("The investigation request allowance is exhausted")
        request_number = count + 1
        connection.execute(
            "INSERT INTO investigation_model_requests (investigation_id, call_id, request_number) VALUES (%s, %s, %s)",
            (investigation_id, call_id, request_number),
        )
        connection.execute(
            "UPDATE investigations SET model_requests=%s WHERE investigation_id=%s",
            (request_number, investigation_id),
        )
        return {
            "request_number": request_number,
            "remaining": request_limit - request_number,
            "new_request": True,
        }

    def create_resolution_again(
        self,
        *,
        incident_id: str,
        request_id: str,
        prior_assessment_id: str,
        reviewer_feedback: str | None = None,
        source_plan_id: str | None = None,
        source_plan_version: int | None = None,
    ) -> tuple[InvestigationIdentity, bool]:
        """Create a new five-request investigation after reviewer feedback."""
        if not request_id or not prior_assessment_id:
            raise ValueError("A new request ID and prior assessment ID are required")
        with self.store.transaction() as connection:
            return self.create_resolution_again_on(
                connection,
                incident_id=incident_id,
                request_id=request_id,
                prior_assessment_id=prior_assessment_id,
                reviewer_feedback=reviewer_feedback,
                source_plan_id=source_plan_id,
                source_plan_version=source_plan_version,
            )

    @classmethod
    def create_resolution_again_on(
        cls,
        connection,
        *,
        incident_id: str,
        request_id: str,
        prior_assessment_id: str,
        reviewer_feedback: str | None = None,
        source_plan_id: str | None = None,
        source_plan_version: int | None = None,
    ) -> tuple[InvestigationIdentity, bool]:
        """Create or reuse a resolution investigation inside a caller transaction."""
        if not request_id or not prior_assessment_id:
            raise ValueError("A new request ID and prior assessment ID are required")
        prior_request = connection.execute(
            "SELECT * FROM investigations WHERE incident_id=%s AND request_id=%s FOR UPDATE",
            (incident_id, request_id),
        ).fetchone()
        if prior_request:
            if (
                prior_request["agent"] != "resolve"
                or prior_request["prior_assessment_id"] != prior_assessment_id
                or prior_request["reviewer_feedback"] != reviewer_feedback
                or prior_request["source_plan_id"] != source_plan_id
                or prior_request["source_plan_version"] != source_plan_version
            ):
                raise IdempotencyConflict("Resolution request ID already identifies different data")
            return cls.identity_from_row(prior_request), False
        previous = connection.execute(
            """
            SELECT assessments.assessment_id
            FROM assessments
            JOIN investigations USING (investigation_id)
            WHERE assessments.incident_id=%s
              AND assessments.assessment_id=%s
              AND investigations.agent='resolve'
            """,
            (incident_id, prior_assessment_id),
        ).fetchone()
        if previous is None:
            raise KeyError(prior_assessment_id)
        created = connection.execute(
            """
            INSERT INTO investigations
                (investigation_id, incident_id, agent, request_id, reviewer_feedback, prior_assessment_id,
                 source_plan_id, source_plan_version)
            VALUES (%s, %s, 'resolve', %s, %s, %s, %s, %s)
            RETURNING *
            """,
            (uuid4().hex, incident_id, request_id, reviewer_feedback, prior_assessment_id,
             source_plan_id, source_plan_version),
        ).fetchone()
        return cls.identity_from_row(created), True

    def register_evidence(self, investigation_id: str, evidence: EvidenceItem) -> bool:
        document = evidence.model_dump(mode="json")
        with self.store.transaction() as connection:
            row = connection.execute(
                """
                INSERT INTO investigation_evidence (investigation_id, reference, document)
                VALUES (%s, %s, %s)
                ON CONFLICT (investigation_id, reference) DO NOTHING
                RETURNING reference
                """,
                (investigation_id, evidence.reference, Jsonb(document)),
            ).fetchone()
            if row:
                return True
            previous = connection.execute(
                "SELECT document FROM investigation_evidence WHERE investigation_id=%s AND reference=%s",
                (investigation_id, evidence.reference),
            ).fetchone()
            if previous is None or previous["document"] != document:
                raise IdempotencyConflict("Evidence reference already identifies different data")
            return False

    def reserve_evidence_read(
        self,
        *,
        investigation_id: str,
        read_id: str,
        read_limit: int,
    ) -> dict:
        with self.store.transaction() as connection:
            investigation = connection.execute(
                "SELECT agent, evidence_reads FROM investigations WHERE investigation_id=%s FOR UPDATE",
                (investigation_id,),
            ).fetchone()
            if investigation is None:
                raise KeyError(investigation_id)
            if not read_id:
                raise ValueError("Evidence read ID is required")
            if read_limit != evidence_read_limit_for(investigation["agent"]):
                raise ValueError("Evidence read limit does not match the agent policy")
            prior = connection.execute(
                "SELECT read_number FROM investigation_evidence_reads WHERE investigation_id=%s AND read_id=%s",
                (investigation_id, read_id),
            ).fetchone()
            if prior:
                count = investigation["evidence_reads"]
                return {
                    "read_number": prior["read_number"],
                    "remaining": max(0, read_limit - count),
                    "new_read": False,
                }
            count = investigation["evidence_reads"]
            if count >= read_limit:
                raise RequestLimitExceeded("The investigation evidence-read allowance is exhausted")
            read_number = count + 1
            connection.execute(
                "INSERT INTO investigation_evidence_reads (investigation_id, read_id, read_number) VALUES (%s, %s, %s)",
                (investigation_id, read_id, read_number),
            )
            connection.execute(
                "UPDATE investigations SET evidence_reads=%s WHERE investigation_id=%s",
                (read_number, investigation_id),
            )
            return {
                "read_number": read_number,
                "remaining": read_limit - read_number,
                "new_read": True,
            }

    def evidence_for(self, investigation_id: str) -> list[EvidenceItem]:
        with self.store.transaction() as connection:
            rows = connection.execute(
                "SELECT document FROM investigation_evidence WHERE investigation_id=%s ORDER BY reference",
                (investigation_id,),
            ).fetchall()
            return [EvidenceItem.model_validate(row["document"]) for row in rows]

    def request_count(self, investigation_id: str) -> int:
        with self.store.transaction() as connection:
            row = connection.execute(
                "SELECT model_requests FROM investigations WHERE investigation_id=%s",
                (investigation_id,),
            ).fetchone()
            if row is None:
                raise KeyError(investigation_id)
            return row["model_requests"]

    def assessment(self, assessment_id: str) -> dict:
        with self.store.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM assessments WHERE assessment_id=%s",
                (assessment_id,),
            ).fetchone()
            if row is None:
                raise KeyError(assessment_id)
            return dict(row)

    def save_assessment(
        self,
        *,
        incident_id: str,
        investigation_id: str,
        assessment_id: str,
        document: dict,
        call_id: str | None = None,
        status: str = "completed",
    ) -> bool:
        if not assessment_id:
            raise ValueError("Assessment ID is required")
        with self.store.transaction() as connection:
            investigation = connection.execute(
                "SELECT incident_id FROM investigations WHERE investigation_id=%s FOR UPDATE",
                (investigation_id,),
            ).fetchone()
            if investigation is None or investigation["incident_id"] != incident_id:
                raise ValueError("Assessment incident does not match its investigation")
            if call_id is not None:
                self._link_call(connection, call_id, incident_id, investigation_id)
            existing = connection.execute(
                "SELECT * FROM assessments WHERE assessment_id=%s FOR UPDATE",
                (assessment_id,),
            ).fetchone()
            if existing:
                if (existing["investigation_id"], existing["call_id"], existing["document"]) != (
                    investigation_id,
                    call_id,
                    document,
                ):
                    raise IdempotencyConflict("Assessment ID already identifies different data")
                return False
            connection.execute(
                """
                INSERT INTO assessments
                    (assessment_id, incident_id, investigation_id, call_id, status, document)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (assessment_id, incident_id, investigation_id, call_id, status, Jsonb(document)),
            )
            connection.execute(
                "UPDATE investigations SET status=%s WHERE investigation_id=%s",
                (status, investigation_id),
            )
            return True

    def save_triage_and_queue_resolution(
        self,
        *,
        incident_id: str,
        investigation_id: str,
        assessment_id: str,
        call_id: str | None,
        assessment: dict,
        request_id: str,
        question: str,
    ) -> bool:
        """Commit triage before queueing its independent resolution request."""
        if not question.strip() or not request_id.strip():
            raise ValueError("A neutral question and request ID are required")
        with self.store.transaction() as connection:
            investigation = connection.execute(
                "SELECT incident_id, agent FROM investigations WHERE investigation_id=%s FOR UPDATE",
                (investigation_id,),
            ).fetchone()
            if investigation is None or investigation["incident_id"] != incident_id or investigation["agent"] != "triage":
                raise ValueError("Resolution dispatch requires a triage investigation for this incident")
            if call_id is not None:
                self._link_call(connection, call_id, incident_id, investigation_id)
            prior = connection.execute(
                "SELECT incident_id, investigation_id, call_id, document FROM assessments WHERE assessment_id=%s FOR UPDATE",
                (assessment_id,),
            ).fetchone()
            if prior is None:
                connection.execute(
                    """
                    INSERT INTO assessments
                        (assessment_id, incident_id, investigation_id, call_id, status, document)
                    VALUES (%s, %s, %s, %s, 'completed', %s)
                    """,
                    (assessment_id, incident_id, investigation_id, call_id, Jsonb(assessment)),
                )
            elif (prior["incident_id"], prior["investigation_id"], prior["call_id"], prior["document"]) != (
                incident_id,
                investigation_id,
                call_id,
                assessment,
            ):
                raise IdempotencyConflict("Assessment ID already identifies different data")
            connection.execute(
                "UPDATE investigations SET status='completed' WHERE investigation_id=%s",
                (investigation_id,),
            )
            job_id = "resolve:" + request_id
            job_document = {
                "request_id": request_id,
                "triage_assessment_id": assessment_id,
                "investigation_question": question,
            }
            row = connection.execute(
                """
                INSERT INTO jobs (job_id, incident_id, kind, document)
                VALUES (%s, %s, 'resolve', %s)
                ON CONFLICT (job_id) DO NOTHING
                RETURNING job_id
                """,
                (job_id, incident_id, Jsonb(job_document)),
            ).fetchone()
            if row:
                return True
            existing = connection.execute(
                "SELECT incident_id, kind, document FROM jobs WHERE job_id=%s",
                (job_id,),
            ).fetchone()
            if existing is None or (existing["incident_id"], existing["kind"], existing["document"]) != (
                incident_id,
                "resolve",
                job_document,
            ):
                raise IdempotencyConflict("Resolution request ID already identifies different data")
            return False

    def link_model_call(self, call_id: str, investigation_id: str) -> None:
        with self.store.transaction() as connection:
            investigation = connection.execute(
                "SELECT incident_id FROM investigations WHERE investigation_id=%s",
                (investigation_id,),
            ).fetchone()
            if investigation is None:
                raise KeyError(investigation_id)
            self._link_call(connection, call_id, investigation["incident_id"], investigation_id)

    @staticmethod
    def identity_from_row(row) -> InvestigationIdentity:
        return InvestigationIdentity(
            incident_id=row["incident_id"],
            investigation_id=row["investigation_id"],
            agent=row["agent"],
            request_id=row["request_id"],
        )

    @staticmethod
    def _link_call(connection, call_id: str, incident_id: str, investigation_id: str) -> None:
        if not call_id:
            raise ValueError("Call ID is required")
        row = connection.execute(
            """
            UPDATE model_calls
            SET investigation_id=%s
            WHERE call_id=%s
              AND incident_id=%s
              AND (investigation_id IS NULL OR investigation_id=%s)
            RETURNING call_id
            """,
            (investigation_id, call_id, incident_id, investigation_id),
        ).fetchone()
        if row is None:
            raise IdempotencyConflict("Model call is missing or linked to another investigation")
