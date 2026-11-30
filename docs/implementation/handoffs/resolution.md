# Resolution and recovery handoff

## Scope

This branch adds the resolution planning and recovery checks.
It does not change supplied Airflow files or sample data.
The resolution model and its validated plan remain separate.

## Interfaces

Call `independent_resolution_request` before resolution model use.
It removes the prior triage conclusion from the request.
Pass the returned request and model assessment to `assemble_recovery_plan`.
The function preserves skip and escalation decisions.
It returns a stopped investigation without a plan.
It keeps the model decision when policy adjusts the plan.

Call `store_resolution_result` to store a plan and its assessment link.
The link identifies one plan ID and version.
Call `assessment_id_for_plan` to find that exact assessment ID.
The link is stored in incident activity as `resolution_plan_assessment`.

## Recovery limits

The adapter prepares only supported, evidence-based operations.
Executable repairs remain subject to policy and human approval.
Unsupported repair work becomes a manual remediation finding.
Verification requires an exact task rerun in the plan.
The verification path makes no model request.

## Checks

The focused context, resolution, history, Airflow, and recovery checks passed.
Result: 34 tests passed.
The project test configuration reports an unset pytest-asyncio loop scope.
PostgreSQL and live Airflow checks did not run.
