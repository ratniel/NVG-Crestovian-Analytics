# Consolidation handoff

## Status

The local branch is `codex/agent-consolidation`.
The integrated code commit is `79f9154bdd4def066a067bea110dea5f3ac49659`.
The branch is ready for parent review.
Do not start the live stack before that review.

The source baseline is `6bea23155debcb721213c5404e2a0fe9d465f711`.
All four owner branches share this base.
The integration added the shared foundation once.
It then added triage, resolution, and service commits in order.

The user approved the application package layout for this implementation.
The migration to `app/agents/` and the related application packages is complete on this branch.
This approval does not include changes to the supplied `airflow/` or `mock_data/` files.
Those files remain unchanged.

## Branch and commit record

| Package | Reviewed head | Final owner commit | Integration result |
| --- | --- | --- | --- |
| Luna 1, foundation | `e181bda` | `eef308c` | `81c34a6` |
| Luna 2, triage runtime | `c043a47` | `91d57d1` | `0f932a2` |
| Luna 3, resolution | `537cc0d` | `161beeb` | `dc9cc7d` |
| Luna 4, services | `96f63f7` | `fecdc4b` | `69e5019` |
| Integration read fix | — | — | `79f9154` |

The source worktree had approved design documents outside Git.
I read those documents for this work.
I did not add those unrelated files to this branch.
The owner handoffs are in this directory.

## Review resolution

| Review point | Result | Evidence or limit |
| --- | --- | --- |
| L1: hide nested triage conclusions | Fixed | Resolution context uses permitted fields. It preserves factual evidence and prior resolution records. |
| L1: per-investigation counters | Fixed | Runtime reservations use investigation IDs and separate 3/5 request limits. |
| L1: approval and rejection race | Fixed | Plan creation and state changes lock incident, then plan. Database concurrency checks remain unverified. |
| L1: unavailable configuration | Fixed | Context distinguishes read failure, verified absence with a default, and unrelated settings. |
| L1: shared reasoning validation | Fixed | One validator checks sentence and word limits at runtime and storage boundaries. |
| L2: triage source access | Fixed | Triage rejects source, configuration, and schema reads at execution. |
| L2: background resolution | Fixed | The workflow saves triage before it queues one resolution request. The private route uses the shared workflow. |
| L2: triage facts in resolution | Fixed | Resolution receives cited facts from the triage investigation. It does not receive triage conclusions. |
| L2: policy citations | Fixed | Policy uses registered references. The runtime checks the final references after policy adjustment. |
| L2: provider response size | Fixed | The provider reader stops at 131,072 bytes. Overflow keeps usage unknown and the full reservation. |
| L3: independent resolution input | Fixed | Resolution filters conclusions and keeps cited facts with their source identity. |
| L3: plan and assessment storage | Fixed | One transaction stores the plan and immutable assessment link. Recovery checks the exact approval and successful operation results. |
| L4: reviewer authentication | Deferred by user | Reviewer name is an unverified audit label. The app has no reviewer login or pipeline permission checks. |
| L4: dashboard polling | Fixed | The list uses batched summaries. It loads full history for the selected incident. |
| L4: submission text | Deferred by user | `SUBMISSION.md` and the assignment `README.md` were not changed. |
| Integration: plan assessment lookup | Fixed in `79f9154` | `get_plan` and selected-plan summaries return the exact `assessment_id`. The storage test needs PostgreSQL. |

## Storage and interfaces

The migration adds investigation, request, evidence, assessment, and plan-assessment tables.
It adds `investigation_id` to model call records.
It keeps the incident, plan, approval, operation, and budget tables.
It does not reset data or daily budget charges.

Use `build_initial_context` to build factual agent input.
Use `register_context_evidence` to save initial facts.
Use `validate_assessment_reasoning` to check final reasoning.
Use `InvestigationStore.create_or_get` for request identity.
Use `InvestigationStore.reserve_evidence_read` for read limits.
Use `Worker.reserve_model_call` for request and budget reservations.
Use `Worker.reject_plan_and_queue_resolution` for confirmed Resolve again.
Use `Worker.create_plan_with_assessment` to store one plan version and its assessment.
Use `Worker.get_plan` to read the exact assessment ID for one plan version.
Use `Worker.list_incident_summaries` for bounded dashboard list data.

The selected-plan summary includes `assessment_id` or `null`.
The plan reader returns `assessment_id` at the top level.
The reviewer retry route uses the plan reader.
The routes and JavaScript do not query the plan-assessment table.

## Files changed

The integration changed application code in `app/agents/`, `app/api/`, `app/domain/`, `app/integrations/`, `app/observability/`, `app/storage/`, and `app/workflows/`.
It updated the public, private, and worker entry modules.
It updated the dashboard and its styles.
It added focused Python and JavaScript tests.
It added one storage lookup test for exact plan versions.
It added package handoffs and two fixture screenshots.
It removed the obsolete request and tool limit settings from `.env.example`.
It did not change credentials or `.env`.

The supplied `airflow/` files are unchanged.
The supplied `mock_data/` files are unchanged.
`SUBMISSION.md` and the assignment `README.md` are unchanged.

## Checks

| Check | Result |
| --- | --- |
| Triage, context, policy, pricing, and Airflow tests | 64 passed |
| Resolution, history, recovery, Airflow, and context tests | 44 passed |
| Service, route, runtime, and resolution tests without database fixtures | 44 passed |
| Dashboard helper tests | 8 passed |
| Full repository suite | 95 passed; 82 database fixtures could not connect |
| Python compile check | Passed |
| Entry-point import check | Passed for `app.main`, `app.resolve_service`, and `app.worker_main` |
| JavaScript syntax check | Passed |
| `git diff --check` | Passed |

The full suite used unique test schemas.
PostgreSQL refused the connection to `127.0.0.1:5432`.
The database fixtures stopped before schema creation.
The exact plan-version storage test remains unverified.

No live model or Airflow check ran.
No live stack started or stopped.
No live plan was approved.

## Screenshots and limits

The dashboard screenshots use synthetic fixture data.
They do not show a live recovery.

- [Plan awaiting review](services-dashboard-tryout.jpg)
- [Synthetic confirmed recovery](services-dashboard-resolved.jpg)

The internal resolution route trusts loopback and private-network access.
It has no service credential check.
A compromised private-network peer can trigger model work and read an assessment.
The user deferred authentication for this local proof of concept.
Keep this service on a trusted local network.

Luna 4 copied two screenshots to the source worktree's untracked `docs/submission/screenshots/` directory.
The user confirmed that these screenshots must stay in the source checkout.
The user may add them to the assignment `README.md` after the implementation is confirmed to work.
No screenshot or submission text is in the integration branch.
No source code, `SUBMISSION.md`, or assignment `README.md` changed.

The user has not approved live demonstration work.
PostgreSQL concurrency, live provider compatibility, and real Airflow recovery remain pending.
The parent must review this branch before any live demonstration.
