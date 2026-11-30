"""Reviewer actions for stored recovery plans."""
from fastapi import APIRouter, Request
from pydantic import BaseModel, ConfigDict, Field

from app.storage.worker import ConflictError
from app.workflows.resolution import assessment_id_for_plan


router = APIRouter()


class ResolveAgainRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    version: int = Field(ge=1)
    request_id: str = Field(min_length=1, max_length=128)
    reviewer_feedback: str | None = Field(default=None, max_length=1200)


@router.post("/plans/{plan_id}/resolve-again")
def resolve_again(plan_id: str, command: ResolveAgainRequest, request: Request):
    worker = request.app.state.worker
    try:
        assessment_id = assessment_id_for_plan(worker, plan_id, command.version)
    except KeyError:
        raise ConflictError("The stored plan has no linked resolution assessment")
    feedback = command.reviewer_feedback or None
    identity, created = worker.reject_plan_and_queue_resolution(
        plan_id=plan_id,
        version=command.version,
        request_id=command.request_id,
        prior_assessment_id=assessment_id,
        reviewer_feedback=feedback,
    )
    worker.update_incident(
        identity.incident_id,
        "resolving",
        reason="Reviewer requested a new investigation.",
    )
    return {
        "plan_id": plan_id,
        "version": command.version,
        "incident_id": identity.incident_id,
        "request_id": command.request_id,
        "investigation_id": identity.investigation_id,
        "created": created,
        "status": "resolving",
    }
