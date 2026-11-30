from datetime import datetime
from typing import Any, Literal, Optional

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator


class ActionTarget(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    airflow_instance: str = Field(min_length=1)
    dag_id: str = Field(min_length=1)
    run_id: str = Field(min_length=1)
    task_id: str = Field(min_length=1)
    map_index: int = Field(default=-1, ge=-1)
    observed_try_number: int = Field(ge=0)

    def task_key(self) -> str:
        import json
        values = [self.airflow_instance, self.dag_id, self.run_id, self.task_id, self.map_index]
        return "task:" + json.dumps(values, separators=(",", ":"))


class AttemptRecord(BaseModel):
    try_number: int = Field(ge=1)
    state: str
    observed_at: AwareDatetime
    evidence_refs: list[str] = Field(default_factory=list)


class TaskSnapshot(BaseModel):
    target: ActionTarget
    state: str
    native_retry_pending: bool | None = None
    retries_remaining: int | None = Field(default=None, ge=0)
    observed_at: AwareDatetime | None = None


class PipelineEvent(BaseModel):
    event_id: str
    pipeline_id: str
    pipeline_type: str
    timestamp: AwareDatetime
    status: Literal["failed", "succeeded", "degraded"]
    error_code: Optional[str] = None
    error_message: Optional[str] = None
    rows_processed: Optional[int] = None
    rows_expected: Optional[int] = None
    duration_seconds: Optional[int] = None
    expected_duration_seconds: Optional[int] = None
    retry_count: int | None = Field(default=None, ge=0)
    target: ActionTarget | None = None
    attempt_history: list[AttemptRecord] | None = None
    metadata: Optional[dict[str, Any]] = None


class TriageDecision(BaseModel):
    event_id: str
    action: Literal["retry", "skip", "escalate"]
    reasoning: str
    confidence: Literal["high", "medium", "low"] = "low"
    evidence_refs: list[str] = Field(default_factory=list)
    missing_evidence: list[str] = Field(default_factory=list)
    cause: str | None = None
    incident_id: str | None = None
    investigation_id: str | None = None
    assessment_id: str | None = None
    call_id: str | None = None
    investigation_status: Literal["completed", "stopped"] | None = None
    target: ActionTarget | None = None
    investigation_question: str | None = None
    stop_reason: str | None = None


class ResolveRequest(BaseModel):
    dag_id: str
    task_id: str
    airflow_url: str = Field(default="http://localhost:8080", exclude=True, repr=False)
    airflow_user: str = Field(default="admin", exclude=True, repr=False)
    airflow_password: str = Field(default="admin", exclude=True, repr=False)
    target: ActionTarget | None = None
    pipeline_id: str | None = None
    pipeline_type: str = "batch_etl"
    incident_id: str | None = None
    triage: TriageDecision | None = None
    question: str | None = None
    attempt_history: list[AttemptRecord] | None = None


class ResolveDecision(BaseModel):
    dag_id: str
    task_id: str
    action: Literal["retry", "skip", "escalate"]
    reasoning: str
    confidence: Literal["high", "medium", "low"] = "high"
    llm_calls: Optional[int] = None
    tokens_used: Optional[int] = None
    tool_calls: Optional[list[str]] = None

    status: str = "assessment"
    proposed_action: Literal["retry", "skip", "escalate"] | None = None
    incident_id: str | None = None
    investigation_id: str | None = None
    assessment_id: str | None = None
    call_id: str | None = None
    investigation_status: Literal["completed", "stopped"] | None = None
    target: ActionTarget | None = None
    stop_reason: str | None = None
    plan_id: str | None = None
    plan_version: int | None = None
    evidence_refs: list[str] = Field(default_factory=list)
    missing_evidence: list[str] = Field(default_factory=list)
    operation_results: list[dict[str, Any]] = Field(default_factory=list)
    verification_status: str | None = None


class PlanOperation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    operation_id: str = Field(min_length=1)
    kind: Literal["rerun_task", "set_variable", "manual"]
    target: ActionTarget
    expected_state: str | None = None
    setting_key: str | None = None
    setting_exists: bool | None = None
    expected_value: str | None = None
    new_value: str | None = None
    description: str = ""

    @model_validator(mode="after")
    def required_preconditions(self):
        if self.kind == "rerun_task" and not self.expected_state:
            raise ValueError("A task rerun requires expected_state")
        if self.kind == "set_variable":
            if not self.setting_key or self.setting_exists is None or self.new_value is None:
                raise ValueError("A setting operation requires its key, existence, and new value")
            if self.setting_exists and self.expected_value is None:
                raise ValueError("An existing setting requires its old value")
            if not self.setting_exists and self.expected_value is not None:
                raise ValueError("An absent setting cannot have an old value")
        return self

    def resource_key(self) -> str:
        import json
        if self.kind == "set_variable":
            return "setting:" + json.dumps([self.target.airflow_instance, self.setting_key], separators=(",", ":"))
        return self.target.task_key()


class RecoveryPreconditions(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_definitions: list[dict[str, Any]]
    preserved_tasks: list[TaskSnapshot] = Field(default_factory=list)


class RecoveryPlan(BaseModel):
    model_config = ConfigDict(extra="forbid")
    plan_id: str = Field(min_length=1)
    incident_id: str = Field(min_length=1)
    version: int = Field(default=1, ge=1)
    pipeline_type: str = "batch_etl"
    target: ActionTarget
    action: Literal["retry", "skip", "escalate"] = "escalate"
    proposed_action: Literal["retry", "skip", "escalate"] = "retry"
    status: str = "pending_approval"
    executable: bool = False
    reasoning: str
    operations: list[PlanOperation] = Field(default_factory=list)
    evidence_refs: list[str] = Field(default_factory=list)
    missing_evidence: list[str] = Field(default_factory=list)
    triage: TriageDecision | None = None
    recovery_basis: Literal["verified_repair", "upstream_recovered"] | None = None
    preconditions: RecoveryPreconditions | None = None
    attempt_history: list[AttemptRecord] | None = None

    @model_validator(mode="after")
    def same_run_operations(self):
        root = self.target
        identities = set()
        for operation in self.operations:
            target = operation.target
            if (target.airflow_instance, target.dag_id, target.run_id) != (root.airflow_instance, root.dag_id, root.run_id):
                raise ValueError("All operations must refer to the selected run")
            if operation.operation_id in identities:
                raise ValueError("Operation identifiers must be unique within a plan")
            identities.add(operation.operation_id)
        return self
