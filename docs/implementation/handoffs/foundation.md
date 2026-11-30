# Foundation handoff

## Branch and commits

- Branch: `codex/shared-foundation`.
- Worktree: `/Users/ratniel/.codex/worktrees/d4f6/NVG-Crestovian-Analytics`.
- Baseline commit: `39877292b540be700c873a985238f5c0a986c0c9`.
- Final implementation commit: `dfe70d79a8250b9eb60a9b043631515d005c6a04`.
- Final handoff commit: `eef308c84d29f774aee43b54459bc640f2aa7bd9`.

## Shared context

Use `app.agents.context` for agent context and evidence models.
Use `build_initial_context` to build one investigation context.
Use `register_context_evidence` to store its initial evidence.
The context includes stable references for each supplied section.
It marks missing evidence as unavailable.
It records unknown observation times as `null`.
It limits prior run history to seven entries.
It marks bounded text and evidence.
It removes credentials and all nested triage fields from resolution input.
It adds configuration only for the `web_analytics` target.
It marks a failed configuration read as unavailable.
It keeps a verified missing setting distinct from a failed read.

```python
build_initial_context(
    *,
    identity: InvestigationIdentity,
    target: Any = None,
    catalog: Any = None,
    original_observation: Any = None,
    attempt_history: list[Any] | None = None,
    prior_run_history: list[Any] | None = None,
    fresh_state: Any = None,
    remaining_requests: int,
    evidence: list[EvidenceItem] | None = None,
    investigation_question: str | None = None,
    configuration: Any = None,
    gathered_facts: list[EvidenceItem] | None = None,
    reviewer_feedback: str | None = None,
    previous_resolution: Any = None,
) -> InvestigationContext
```

`InvestigationIdentity` fields are `incident_id`, `investigation_id`, `agent`, and `request_id`.
`EvidenceItem` fields are `reference`, `source`, `observed_at`, `available`, `authority`, `data`, `truncated`, and `error`.
`AssessmentIdentity` fields are `assessment_id`, `incident_id`, `investigation_id`, and `call_id`.
`StoredAssessment` carries the identity, agent, target, status, action, reasoning, confidence, cause, evidence references, missing evidence, investigation question, and stop reason.
`StoredAssessment` checks the sentence and word limits for its agent.
`validate_assessment_reasoning` applies the same limits at the live assessment boundary.

## Storage interfaces

Use `InvestigationStore.create_or_get` for idempotent request delivery.
Use a new `request_id` for a confirmed new resolution investigation.
The new investigation keeps the incident ID and starts a fresh allowance.
Use `Worker.reserve_model_call` for each provider request.
Pass the investigation ID and the agent request limit.
This call reserves the request and daily budget in one transaction.
The current agent runtime does not pass these arguments yet.
Luna 2 owns that runtime integration.
The triage limit is 3 requests.
The resolution limit is 5 requests.
The shared UTC-day budget defaults to `$3.00`.
Use `InvestigationStore.reserve_evidence_read` for per-investigation read limits.
The triage read limit is 2.
The resolution read limit is 4.

```python
InvestigationStore.create_or_get(
    *, incident_id: str, agent: str, request_id: str | None = None,
    investigation_id: str | None = None,
) -> tuple[InvestigationIdentity, bool]

InvestigationStore.reserve_evidence_read(
    *, investigation_id: str, read_id: str, read_limit: int,
) -> dict

Worker.reject_plan_and_queue_resolution(
    *, plan_id: str, version: int, request_id: str,
    prior_assessment_id: str, reviewer_feedback: str | None = None,
) -> tuple[InvestigationIdentity, bool]

Worker.create_plan_with_assessment(plan, assessment_id) -> dict
Worker.list_incident_summaries(limit=100) -> list[dict]
Worker.get_plan(plan_id, version=None) -> dict
```

`Worker.create_plan_with_assessment` stores the plan and its resolution assessment link in one transaction.
It checks the assessment agent, incident, investigation identity, and target.
Each assessment can identify one plan version.
`Worker.list_incident_summaries` returns at most 500 records with the latest event, activity, plan, and usage.
It uses batched reads and does not return full incident histories.
Each selected plan includes its linked `assessment_id`, or `null` when it has no link.
The `GET /incident-summaries` route uses this summary interface.
The dashboard uses this route.
`Worker.get_plan` returns the exact version's `assessment_id` at the top level.
The integration added this read field in commit `79f9154`.

`Worker.reject_plan_and_queue_resolution` rejects the exact latest unapproved plan.
It stores the feedback and prior assessment link.
It creates or reuses one resolution investigation.
It queues one resolution job in the same transaction.
It locks the incident row before the plan row.
Plan creation, approval, rejection, and execution use this lock order.
It returns the investigation identity and a created flag.
`False` means the request reused its stored investigation and job.
The method rejects stale, approved, or executing plans.

Use `InvestigationStore.save_triage_and_queue_resolution` for background triage handoff.
It stores the assessment before it queues resolution.
Public triage must not call this method.
Use `InvestigationStore.save_assessment` for a final assessment.
Pass `call_id=None` when no provider response exists.

The database migration adds investigation, request, evidence, assessment, and plan-assessment tables.
It adds `investigation_id` to `model_calls`.
It keeps the existing incident, plan, approval, operation, and budget records.
The existing `budget_days` and `model_calls` tables remain the daily ledger.

## Ownership

Foundation owns `app/config.py`, `app/domain/`, `app/storage/`, and `app/agents/context.py`.
Foundation owns the migration commit and its compatibility imports.
Triage owns `app/agents/triage_agent.py`, `app/agents/runtime.py`, `app/agents/tools.py`, its prompt, provider integration, and triage workflow.
Resolution owns `app/agents/resolve_agent.py`, its prompt, resolution workflow, recovery workflow, and Airflow integration.
Service work owns API routes, the worker entry point, job delivery, dashboard behavior, and service clients.
Use the shared storage methods above.
Do not copy request counters, budget checks, or plan rejection rules.

## Checks and limits

The context, model pricing, triage, and Airflow checks passed.
The focused run passed 46 tests.
Python compile checks passed for `app/` and `tests/`.
The application entry modules imported successfully.
`git diff --check` passed.
The storage tests cover request limits, daily budget rollback, evidence limits, duplicate delivery, atomic Resolve again, plan-assessment links, and incident summaries.
The storage and service tests could not connect to PostgreSQL.
The sandbox blocked the connection to `127.0.0.1:5432`.
The tests stopped before database initialization.
The integration test for exact plan-version links also needs the isolated test database.
No stack was started or stopped.
No supplied `airflow/` or `mock_data/` file changed.
Run the storage checks with the permitted isolated PostgreSQL test database.
Do not use the application incident database for these checks.
