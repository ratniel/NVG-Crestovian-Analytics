---
id: 02
status: closed
blocked_by: [01]
---
# Agents and evidence tools

Implement two LlamaIndex FunctionAgent configurations.
Use the `app/agents/` layout in AGENTS.md.
Keep prompts in separate files.
Use one shared tools.py file.

Use the core contracts, store, and policy checks.
Bound model calls, evidence calls, elapsed time, and context size.
Validate model output with typed contracts.
Do not use keyword parsing as a fallback.
Route each provider request through the shared budget ledger.
Disable hidden provider retries.
Record token use and preserve unknown usage.
Remove credentials before model calls and trace export.
Link Phoenix agent, model, and tool spans to the incident.

Provide tools for catalog policy, event-time history, same-run attempts, bounded multi-log reads, local DAG source, live task state, permitted configuration, and read-only schema.
Use a backend interface so the Airflow ticket can connect these tools.
Only background triage can delegate a specific configuration or schema question to the remote resolution service.
The public triage request is assessment only.
Retry-only triage does not delegate automatically.
GitHub history is optional and read-only.

Test a real tool request, tool result, and typed final response with the configured model and pinned dependencies.
Do not silently switch models or price tiers.
Add a repeatable provider smoke command.
Do not export credentials or raw secret-bearing evidence.

## Current runtime state

The user approved the bounded runtime data and Google destination on 30 November 2026.
Production model transmission is enabled.
Phoenix traces remain local.
Ticket 02b is closed for runtime activation and the bounded provider check.
All 88 combined offline tests passed after the integration merge.
Google returned HTTP 503 in the recorded provider check.
Complete live provider compatibility remains unverified.
See [the runtime check record](../results/02b-runtime.md) for the result and limits.

## Offline checkpoint before runtime approval on 30 November 2026

The offline implementation uses `FunctionAgent` and typed final tools.
The PostgreSQL ledger limits each agent to four model requests and eight evidence reads for one incident.
The time limit is 120 seconds across worker restarts.
Batch tools reuse the single evidence reader.
Triage cannot read private configuration or schema.
Only background triage can send a specific question to the private resolver.
The Airflow adapter remains the only executable-plan builder.
Model uncertainty prevents execution and preserves the proposed operations for manual review.

At this checkpoint, production model requests remained disabled pending explicit payload approval.
The runner required `httpx.MockTransport` at this checkpoint.
The activation patch and payload note are review-only files in `/private/tmp/`.
Ticket 02 is closed for the offline implementation.
The code is merged into `codex/agent-mvp`.
Ticket 02b remained open for production activation and the live provider check.
Explicit user permission was pending at this checkpoint.
The earlier four-request provider probe remains exhausted.
It did not verify a final typed decision.

Use this command for the repeatable offline provider check.
Use a new case ID for a new check.
Reuse the same case ID to retain the existing limits.

```sh
uv run python -m scripts.provider_smoke --offline --case-id offline-20261130
```

The command uses the separate PostgreSQL schema `provider_smoke`.
It does not clear prior reservations.
The live command uses the same module without `--offline`.
Do not run the live command until payload approval is recorded.
The model, provider, and price tier must remain unchanged.

The local checks use sample data and HTTP provider substitutes.
After the integration merge, `UV_CACHE_DIR=/private/tmp/nvg-uv-cache uv sync` completed.
All 74 tests passed with `UV_CACHE_DIR=/private/tmp/nvg-uv-cache uv run pytest -q`.
The checks used real PostgreSQL on `localhost:5432`.
The tests include 21 agent checks, 3 HTTP validation checks, 20 core checks, and 30 Airflow and recovery checks.
The test run reported 1,012 dependency deprecation warnings.
The offline smoke command passed with case ID `merge-offline-20261130-970d568`.
It made two mock model requests.
It checked an evidence tool result and a typed final decision.
The runner required `httpx.MockTransport` for these checks.
No Google request was sent for these checks.
Live Airflow and provider compatibility remain unverified.
The official STE reference and FAQ returned HTTP 403.
This document does not claim full ASD-STE100 conformity.
