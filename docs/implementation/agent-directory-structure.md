# Agent application directory structure

## Status

This approved layout accompanies the [implementation contract](agent-investigation-contract.md).
The user authorized moving agent code away from the root `agents/` directory.
`AGENTS.md` now specifies `app/agents/` as the agent package.
The user approved the layout below for application implementation code.
The agent package and the main responsibility packages now use this layout.
Some HTTP and storage code remains in the existing entry and coordinator modules.
The tree defines responsibilities; it does not claim that every listed module exists.
Keep the supplied `airflow/` directory and pipeline definitions unchanged.
Keep supplied `mock_data/` fixtures unchanged.
Do not move or edit those files during application migration.

## Design

Group modules by responsibility inside one Python application package.
Keep both services and the worker in that package.
Separate deployment processes do not require duplicate implementations.
Keep each agent definition and prompt small.
Keep policy, storage, approval, and execution outside agent definitions.

Retain the existing startup commands:

```sh
uvicorn app.main:app
uvicorn app.resolve_service:app
python -m app.worker_main
```

Use thin entry modules to preserve these commands.
Do not introduce a `src/` packaging migration for this change.

## Approved layout

The tree lists modules that own application behavior.
Add `__init__.py` files where needed for Python packages.

```text
app/
├── __init__.py
├── main.py                     # Public service entry point
├── resolve_service.py          # Private resolution entry point
├── worker_main.py              # Worker process entry point
├── config.py                   # Server and per-agent settings
│
├── api/
│   ├── public.py               # Triage, resolution proxy, incidents, plans, approval
│   ├── resolver.py             # Private resolution route
│   └── dependencies.py         # Shared clients, startup, readiness, error mapping
│
├── domain/
│   ├── models.py               # Targets, evidence, contexts, assessments, plans
│   ├── policy.py               # Pipeline-type rules and permitted operations
│   └── errors.py               # Explicit domain errors
│
├── agents/
│   ├── triage_agent.py         # Triage FunctionAgent definition
│   ├── resolve_agent.py        # Resolution FunctionAgent definition
│   ├── context.py              # Initial context assembly and input filtering
│   ├── runtime.py              # Model loop, registered evidence, finalization limits
│   ├── tools.py                # Shared read tools and per-agent tool exposure
│   └── prompts/
│       ├── triage.md
│       └── resolve.md
│
├── workflows/
│   ├── triage.py               # Intake, assessment storage, delegation request
│   ├── resolution.py           # Investigation claims, independent assessment, planning
│   ├── events.py               # Callback routing and queued job processing
│   └── recovery.py             # Approved operations and recovery verification
│
├── integrations/
│   ├── airflow.py              # Trusted Airflow reads and fixed write functions
│   ├── catalog.py              # Catalog loading, DAG mapping, sample history
│   ├── history.py              # Live or sample history with explicit provenance
│   ├── service_clients.py      # Validated HTTP calls between services
│   ├── model_provider.py       # LlamaIndex provider setup and usage parsing
│   └── model_pricing.py        # Known model prices and their sources
│
├── storage/
│   ├── database.py             # Connections, transactions, additive migrations
│   ├── incidents.py            # Captured events and incident activity
│   ├── investigations.py       # Claims, evidence, assessments, call allowances
│   ├── plans.py                # Plans, approvals, operation records and locks
│   ├── jobs.py                 # Durable jobs, claims, leases, duplicate delivery
│   └── budget.py               # Shared reservations, settlement, model call ledger
│
├── observability/
│   ├── tracing.py              # Phoenix spans, usage, cost, and trace identifiers
│   └── redaction.py            # Shared credential removal
│
└── static/
    ├── index.html
    ├── dashboard.js
    └── style.css

airflow/
├── dags/                       # Pipeline definitions and callback capture
└── docker-compose.yml

mock_data/                      # Assignment catalog and sample history
evals/                          # Evaluation inputs and expected results
scripts/                        # Setup, provider checks, evaluation entry points
tests/                          # Tests at the agreed interfaces
docs/implementation/            # Contract, checklist, and check results
```

## Module boundaries

| Package | Owns | Boundary |
| --- | --- | --- |
| `api` | HTTP validation, response mapping, and service startup | Calls workflows. Does not choose repairs. |
| `domain` | Shared data contracts, policy, and errors | Does not import routes, provider clients, or SQL code. |
| `agents` | Model input, prompts, tools, and bounded investigation | Cannot execute remedial writes. |
| `workflows` | Application sequence and state transitions | Uses storage and integrations explicitly. |
| `integrations` | External API and provider access | Does not decide approval or incident outcomes. |
| `storage` | Durable records and atomic state changes | Does not call models or Airflow. |
| `observability` | Sanitized traces and correlation | Does not change workflow outcomes. |

`agents/context.py` assembles model input through explicit read functions.
It does not own HTTP intake or approval checks.
`agents/runtime.py` owns the bounded LlamaIndex interaction.
It does not create recovery operations.
`workflows/resolution.py` connects the independent assessment to validated plan preparation.
`workflows/recovery.py` executes the stored plan after approval checks.

Use explicit function inputs or small existing service objects.
Do not introduce a generic repository framework or a plugin registration framework.
Keep shared tools in one file until their size requires a split.
Do not split models into a file per class.
Add another package only when a real responsibility requires it.

## Current module migration

| Current module | Proposed destination |
| --- | --- |
| `agents/triage_agent.py` | `app/agents/triage_agent.py` |
| `agents/resolve_agent.py` | `app/agents/resolve_agent.py` |
| `agents/tools.py` | `app/agents/tools.py` |
| `agents/prompts/` | `app/agents/prompts/` |
| `app/agent_runtime.py` | `app/agents/runtime.py`; move input assembly to `context.py` |
| `app/main.py` | Route logic to `app/api/public.py`; retain the thin entry module |
| `app/resolve_service.py` | Route logic to `app/api/resolver.py`; retain the thin entry module |
| `app/service.py` | Split startup into `api/dependencies.py`, HTTP clients into `integrations/service_clients.py`, and use-case logic into workflows |
| `app/worker_main.py` | Keep process startup; move HTTP transport to `integrations/service_clients.py` |
| `app/airflow_worker.py` | `app/workflows/events.py` |
| `app/recovery.py` | `app/workflows/recovery.py` |
| `app/airflow.py` | `app/integrations/airflow.py`; move plan assembly to `app/workflows/resolution.py` |
| `app/triage.py` | Catalog functions to `integrations/catalog.py`; orchestration to `workflows/triage.py` |
| `app/history.py` | `app/integrations/history.py` |
| `app/models.py` | `app/domain/models.py` |
| `app/policy.py` | `app/domain/policy.py` |
| `app/store.py` | `app/storage/database.py` |
| `app/worker.py` | Split durable operations among the storage modules; move workflow decisions into workflows |
| `app/llm_client.py` | `app/integrations/model_provider.py` |
| `app/model_pricing.py` | `app/integrations/model_pricing.py` |
| `app/observability.py` | `app/observability/tracing.py` |
| `app/redaction.py` | `app/observability/redaction.py` |
| `app/config.py`, `app/static/` | Keep their current locations |

Move errors out of `app/worker.py` so provider code does not import the storage coordinator for an exception.
Remove the current tool-to-service import dependency for resolver URL validation.
The new final-output delegation flow belongs to workflows, not agent tools.
Avoid circular imports and duplicate compatibility implementations.
Use temporary import shims only when an existing external caller requires them.

## Migration order and checks

1. Create the implementation branch from the current checkout.
2. Preserve existing user changes and decision records.
3. Move domain contracts and shared errors.
4. Move storage and integrations without changing behavior.
5. Move agents and prompt resources.
6. Introduce the explicit context builder and investigation records.
7. Move workflow coordination and HTTP routes.
8. Implement the agreed behavior in small TDD steps.
9. Update container builds and documentation.
10. Run the contract acceptance checks.

Keep the existing agreed HTTP, runner, worker, and adapter test interfaces.
A module move can require import changes without changing those behavioral seams.
Do not create private-method tests solely to verify the directory tree.

Remove the root `agents/` Docker copy after the package moves.
Update the `.dockerignore` allowlist.
Update prompt loading so it resolves from the packaged agent module.
Update catalog paths and source paths that currently depend on parent-directory depth.
Update scripts and tests that import moved modules.
Check that containers include prompt files and can import both service entry points.
Keep the Compose project name, database schema, and existing volumes.

Use additive database migrations for investigation and trace identities.
Do not reset existing incidents, approvals, operations, or model charges during the move.
Do not create speculative modules before their responsibility has code.

## Writing review

The official ASD-STE100 PDF and FAQ returned HTTP 403 during this work.
No complete vocabulary and rule review was possible.
This document does not claim full ASD-STE100 conformity.
