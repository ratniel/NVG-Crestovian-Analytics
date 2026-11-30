# Triage runtime handoff

## Branch and commits

- Branch: `codex/triage-runtime`.
- Worktree: `/Users/ratniel/.codex/worktrees/3d55/NVG-Crestovian-Analytics`.
- Foundation baseline: `77f2609150e4087afdc14341800575dc4331cdda`.
- Foundation changes: `10313213336d9028e9c92df748f38f4c7dbb01a7`, `d97111b4e56d17f9e7a53c9727f2ca802d11c6d7`, `e800560937cf3732c737cd5f79a7e28d03225a21`, `b5f2331ef5d0445eada9e035eb1151533a865712`.
- Triage runtime: `8a14224a91c5793effe88e22e21286be44e2983f`.
- Do not push or merge this branch.

## Files

Triage owns these files:

- `app/agents/runtime.py`
- `app/agents/tools.py`
- `app/agents/triage_agent.py`
- `app/agents/prompts/triage.md`
- `app/integrations/model_provider.py`
- `app/observability/tracing.py`
- `app/workflows/triage.py`
- `tests/test_triage_runtime_contract.py`
- `tests/test_triage_workflow.py`

The foundation owns `app/agents/context.py`, `app/config.py`, `app/domain/`, and `app/storage/`.
Use its interfaces.
Do not add local counters or plan rules.

## Runtime calls

Use `AgentRunner.triage(event, incident_id, request_id=None, persist=True)` for triage.
It returns `TriageDecision`.
Use `run_triage(event, worker, runner, request_id=None, queue_resolution=False, resolution_request_id=None)` for intake.
It stores the decision.
It queues resolution only when the caller asks for it and the decision has a question.

Use `AgentRunner.assess_resolution(request, incident_id, request_id=None, initial_context=None, reviewer_feedback=None, previous_resolution=None)` to request and store a resolution assessment.
It returns `AgentAssessment`.
It does not create a recovery plan.
Pass `reviewer_feedback` and `previous_resolution` only from the stored reviewer job.
Do not add them to `ResolveRequest`.
Use the resolution workflow to create a plan from the stored assessment.

`AgentRunner.resolve(...)` remains for callers that need a `RecoveryPlan`.
It stores the assessment before it prepares the plan.
The plan needs separate approval before execution.

Every provider call uses `Worker.reserve_model_call`.
Pass the investigation ID and the request limit.
This reserves the request and the shared UTC-day budget in one transaction.
Triage allows three requests and two evidence reads.
Resolution allows five requests and four evidence reads.
One response can call one tool.
The final request exposes only `record_assessment`.

## Safety and observability

The runner checks provider URL, model, token limit, streaming mode, and request size.
It redacts credentials from model inputs and traces.
The daily ledger uses the existing `$3.00` UTC-day budget.
Phoenix spans include the incident, investigation, and call IDs.
Stored model usage includes token details, reserved cost, actual cost, trace ID, and span ID.

Resolution context receives the question, reviewer feedback, and prior resolution only when the server passes them.
It does not receive the triage decision.
The evidence tool stores each read with a stable reference.
It keeps backend log cursors when it bounds log text.
A repeated request ID returns its stored assessment without a provider call.

## Checks and limits

The combined offline suite passed 52 tests.
Three evaluation cases could not start because their fixture requires PostgreSQL.
The sandbox denied access to local PostgreSQL on port 5432.
Run the PostgreSQL checks with the permitted isolated test database.
No live model or Airflow check ran.
No stack started or stopped.
The supplied `airflow/` and `mock_data/` files did not change.
