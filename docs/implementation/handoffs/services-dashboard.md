# Services and dashboard handoff

## Changes

The dashboard shows incidents, review plans, recovery results, and task evidence.
The page supports search, incident tabs, and a narrow layout.
The dashboard sends reviewer feedback with an idempotent request ID.

The public `/triage` route stores a triage assessment.
The worker sends accepted triage cases to the private resolution service.
The resolver stores a plan and its assessment link.
The resolver does not execute a recovery action.
The reviewer route rejects the selected plan version and queues one new investigation.

## Screenshots

The tryout image shows a plan that awaits review.
The resolution image shows a synthetic confirmed incident with task results and approval evidence.
The local fixture server supplies both images.
The fixture server does not write to the application.

## Checks

The focused resolution, review, worker, and public triage tests passed.
The dashboard helper tests passed.
Python compile checks, JavaScript syntax checks, and `git diff --check` passed.
The service test that needs PostgreSQL could not run because the sandbox blocked the database connection.
The live Airflow service and live model provider were not checked.

The screenshots use synthetic data.
They do not show results from a live recovery.
