# Live MVP validation

Date: 1 December 2026.
Branch: `codex/agent-consolidation`.
Checkout: `/Users/ratniel/.codex/worktrees/7fd7/NVG-Crestovian-Analytics`.

## Verified sequence

1. Start PostgreSQL, Phoenix, and the Airflow webserver with the supplied Compose file.
2. Build and start `triage`, `resolver`, `worker`, and `airflow-scheduler`.
3. Check `/ready` on the public service.
4. Let Airflow schedule the supplied DAGs.
5. Let native retries finish.
6. Check the stored failure callback and exact task attempt.
7. Check the triage assessment, resolution assessment, and stored plan.
8. Review the exact plan version on the dashboard.
9. Approve the plan before execution.
10. Check operation records and Airflow task results after approval.

Steps 1 through 7 completed with live services and model requests.
The final plan awaits dashboard approval.
Execution and verification remain untested for this plan.
No supplied DAG, callback, fixture, bootstrap script, or Compose file changed.
No bootstrap command ran during this check.
The observed web and legacy market failures came from scheduled runs.
Separate CRM sample events tested the public `/triage` route.

## Live records

- Initial CRM sample incident: `b64df59b-8957-4e67-bfa8-8c911fc40037`.
- Final web incident: `5942703d-ff25-4f14-98f9-1e40ed669f6f`.
- Web run: `scheduled__2026-12-01T06:00:00+00:00`.
- Failed task: `aggregate_metrics`, attempt 4.
- Plan: `plan-a440a96af1244826b538aea2b99fffa0`, version 1.
- Resolution investigation: `a440a96af1244826b538aea2b99fffa0`.
- Resolution assessment: `8cbdebf61b2e4aa5a7b85be7f69fa7bd`.

The plan creates `web_analytics_user_column=user_id`.
It reruns `aggregate_metrics` and `write_summary` in the selected run.
It preserves `extract_raw_events`.
The live Python dry-run preview passed.
The final resolution used two model requests.
Earlier stopped investigations remain in the incident history.

Use the Phoenix `pipeline-triage` project.
Filter spans with `attributes["incident"]["id"] == "INCIDENT_ID"`.
The incident ID is also the Phoenix session ID.
The usage ledger records the requested router and returned model.
The configured router is `openrouter/free`.
Provider requests require zero-price routing.
One earlier provider request returned HTTP 429.
A later investigation exceeded the input limit.
The final investigation completed after context compaction.

## Checks

- Python suite: 199 passed.
- Dashboard tests: 10 passed.
- Pending plans stay in Unapproved after an earlier triage escalation.
- Selected Outcome history incidents stay selected during polling.
- Pipeline IDs replace the generic title when no exact task target exists.
- Offline policy cases: 9 passed.
- Offline operation-stage checks: 8 passed.
- Application image builds and service readiness: passed.
- Live triage, resolution, plan storage, and incident trace correlation: passed.

These checks do not establish live acceptance for all six pipeline scenarios.

## Next task: repeatable demo commands

Implement `make demo-prepare`, `make demo`, and `make demo-live` next.
These commands do not exist yet.
Use fresh run IDs and tracked incident IDs.
Keep direct sample events separate from real failure callbacks.
Seed only the local demo state.
Keep human approval before remedial writes.
Include native retry timing in the demo plan.
Do not edit the supplied pipeline files.
