# Resolution and recovery handoff

## Interfaces

Call `independent_resolution_request(request, runner)` before model input.
It returns the request without triage conclusions.
It also returns cited facts from the stored triage assessment.
The facts keep their registered evidence references.
Pass `result.request` and its facts into resolution context.

Pass the stored assessment and request to `assemble_recovery_plan`.
It preserves skip and stopped states.
It returns model and policy decisions as separate values.
It checks the plan target against the request and assessment.
It rejects retry plans when pipeline policy is unknown.

Call `store_resolution_result` for a completed plan.
It calls `Worker.create_plan_with_assessment` once.
That foundation call stores the plan and assessment link atomically.
It checks the incident, resolution agent, target, and investigation identity.
The result carries the exact `assessment_id` for the plan version.
The shared `Worker.get_plan(plan_id, version)` result returns that exact ID.
The batched selected-plan summary also returns the ID.
The integration added both read fields in commit `79f9154`.

## Recovery

`RecoveryExecutor.verify` reads the exact plan ID and version.
It requires a matching stored approval.
It requires a successful result for every exact plan operation.
It then checks the live task and run state.
This path has no model provider call.

## Checks

Focused offline context, resolution, history, Airflow, and recovery checks passed.
Result: 44 tests passed.
Compile and diff checks passed.
The isolated PostgreSQL URL was not configured.
The PostgreSQL checks did not run.
Live Airflow and provider checks did not run.
