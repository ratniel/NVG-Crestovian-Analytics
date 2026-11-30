# Services and dashboard handoff

## Changes

The dashboard shows incident summaries, review plans, and recovery results.
It uses one batched summary read for the incident list.
It loads plan approval data only for the selected incident.
It keeps the selected incident when the incident stays in the active tab.

The public `/triage` route stores the triage assessment.
The worker sends accepted triage cases to the private resolution service.
The resolver stores each plan with its assessment link in one transaction.
The plan reader returns the linked assessment ID for the exact version.
The resolver does not execute a recovery action.
The reviewer route rejects the selected plan and queues one new investigation.

The resolver checks the stored triage identity and exact task target.
It gives the resolution agent only cited triage facts.
It does not give the resolution agent the triage conclusion.

## Integration commits

The integrated base is `dc9cc7d`.
The services commits are `a8374ad` and `770665f`.

## Screenshots

The tryout image shows a plan that awaits review.
The resolution image shows a synthetic confirmed incident with task results and approval evidence.
The fixture server supplied both images.
The fixture server did not write to the application.
The screenshots use synthetic data.
They do not show a live recovery.

## Checks

The focused Python checks passed: 34 tests.
The dashboard helper checks passed: 8 tests.
Python compile checks passed.
JavaScript syntax checks passed.
`git diff --check` passed.

The PostgreSQL service test could not run because the sandbox blocked the local database connection.
The live Airflow service and live model provider were not checked.

## Integration fix

The reviewer retry route reads the exact assessment ID from `Worker.get_plan()`.
The selected-plan summary also returns this ID.
Commit `79f9154` adds both fields in shared storage.
