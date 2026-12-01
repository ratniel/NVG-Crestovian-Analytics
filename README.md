# Pipeline Triage Agent

Pipeline Triage Agent investigates Airflow failures and degraded output.
It records the evidence behind each `retry`, `skip`, or `escalate` decision.
A resolution agent investigates repairs and prepares plans for human approval.
Python executes approved operations and checks task recovery.

The dashboard shows each incident's progress, evidence, and stored assessments.
The same incident ID links both agents, operation records, and Phoenix traces.

## How it works

1. Airflow sends a failure or degraded output callback to the application.
2. Python stores the event and checks the task's native retry state.
3. Triage investigates after native retries finish. Urgent policy cases can escalate earlier.
4. Resolution investigates when triage supplies an investigation question or a reviewer selects **Resolve**.
5. The reviewer checks the stored plan and its exact operations.
6. Python executes the approved plan version and checks recovery in Airflow.

Both agents use LlamaIndex `FunctionAgent` instances.
Resolution receives factual triage evidence. It does not receive triage's conclusion.
The agents can read evidence and record assessments. They cannot execute remedial writes.

Triage permits three model requests. Resolution permits five model requests.
Each agent reserves its final request for assessment.
Both agents share a USD 3 budget for each UTC day.
PostgreSQL stores budget reservations before provider requests start.

## Requirements

- Use Python 3.11 or later.
- Install `uv`.
- Start Docker with Compose v2 support.
- Use an OpenRouter API key for real model requests.
- Install Node.js if you want to run the dashboard tests.

Run the commands below from the repository root.
Use one checkout at a time for the local stack.

## Quick start

Install dependencies and prepare local settings.

```sh
make setup
```

The setup command creates `.env` when it is absent.
It fills empty local credentials and preserves existing values.
For an existing stack, keep its PostgreSQL credentials and Airflow keys.
See [the existing-stack instructions](docs/local-testing.md#preserve-an-existing-stack) before changing them.

Set these values in `.env`.
Replace the API key placeholder with your OpenRouter API key.

```dotenv
LLM_API_KEY=your-openrouter-api-key
LLM_BASE_URL=https://openrouter.ai/api/v1
LLM_MODEL=openrouter/free
```

Keep `.env` out of Git.
Set `LLM_MODEL` explicitly because the example file can specify another model.

Build and start the stack.

```sh
make run
```

This command starts the public API, private resolver, worker, Airflow, PostgreSQL, and Phoenix.
The resolver uses port 8001 inside the Compose network. It has no host port.

| Interface | Address |
| --- | --- |
| Incident dashboard | [127.0.0.1:8000](http://127.0.0.1:8000) |
| API documentation | [127.0.0.1:8000/docs](http://127.0.0.1:8000/docs) |
| Airflow | [127.0.0.1:8080](http://127.0.0.1:8080) |
| Phoenix | [127.0.0.1:6006](http://127.0.0.1:6006) |

Use `AIRFLOW_USER` and `AIRFLOW_PASSWORD` from `.env` to sign in to Airflow.

## Run a live demo

Start the stack with `make run` before this step.
Check the running services.

```sh
make demo-prepare
```

This command checks readiness. It does not start or restart services.

Run the web analytics case with one task attempt.

```sh
make demo RETRIES=0
```

The command stages the SQL column failure and creates a fresh Airflow run ID.
Airflow executes the task and sends its real callback.
The command waits for stored assessments and checks Phoenix spans.
The dashboard shows the same incident. Airflow shows its DAG run.
The command leaves the recovery plan for human approval.

The retry override applies only to the new task instance.
Run `make demo` without `RETRIES` to retain the DAG's native retry settings.
The default web case has three retries with five minutes between attempts.
`make demo-live` is an alias for `make demo`.

An unresolved plan for `web_analytics_user_column` blocks another web demo.
Fresh run IDs do not remove this shared-configuration conflict.
Review the existing plan before starting another web demo.
The command reports the blocking incident and plan.

Use `SCENARIO` to select another pipeline.

```sh
make demo SCENARIO=crm_sync RETRIES=0
```

The available scenarios are `crm_sync`, `market_feed_legacy`, `risk_scores`, `revenue_daily`, `web_analytics`, and `report_export`.
Each scenario stages a failure in the local demo stack.
The demo keeps previous incidents, approvals, traces, and budget records.

## Review an incident

The dashboard has four tabs.

| Tab | Contents |
| --- | --- |
| Awaiting triage | Incidents waiting for native retries or triage. |
| Triaged | Completed decisions, policy outcomes, resolution work, and plans for review. |
| Approved | Approved plans and recovery work in progress. |
| Confirmed resolutions | Incidents with an observed recovery result. |

Select an incident to inspect its task target, evidence, and agent assessments.
Set the reviewer name in **Settings** before submitting a plan decision.
Review the exact plan version before selecting **Approve and execute**.
Use **Resolve again** to request another approach for an eligible unapproved plan.
The confirmation accepts optional reviewer feedback.

The reviewer name is an unverified audit label.
The local application has no login or pipeline permission checks.

## Inspect traces and records

Open the `pipeline-triage` project in Phoenix.
Use the incident ID shown on the dashboard to filter spans.

```python
attributes["incident.id"] == "YOUR_INCIDENT_ID"
```

The incident ID is also the Phoenix session ID.
Model spans contain sanitized inputs, responses, token usage, and recorded cost.
Tool spans contain evidence reads. Private model thinking is not exposed.

The application stores its records in the `pipeline_app` PostgreSQL schema by default.
Airflow keeps its own metadata tables.
Use the incident API to inspect stored events, assessments, model calls, plans, and operations.

## API

| Endpoint | Purpose |
| --- | --- |
| `POST /triage` | Assess a supplied event and return a structured decision. |
| `POST /resolve` | Investigate a task and prepare a recovery plan. |
| `POST /events` | Capture an Airflow callback for worker processing. |
| `GET /incidents` | List incident summaries. |
| `GET /incidents/{incident_id}` | Read an incident and its stored records. |
| `GET /plans/{plan_id}` | Read a plan, approval, operations, and verification result. |
| `POST /plans/{plan_id}/approve` | Approve the specified plan version and queue execution. |
| `GET /budget` | Read the shared daily budget. |
| `GET /ready` | Check application readiness. |

Use [the API documentation](http://127.0.0.1:8000/docs) for request schemas and other plan actions.
`POST /triage` does not start an Airflow run or automatically invoke resolution.
`POST /resolve` prepares a plan. Human approval starts execution.
`make curl-triage` sends a fixed sample event to the public API.

## Tests and evaluation

Run the Python suite against the local test database.

```sh
make test
```

Run the dashboard tests.

```sh
node --test tests/dashboard-core.test.mjs
```

Run the selected evaluation with a mocked model.

```sh
make eval
```

This evaluation checks nine API decisions and eight operational stages.
The tests use isolated PostgreSQL schemas and external service substitutes.

Run six checks with the real model and controlled sample evidence.

```sh
make demo-verify-six
```

These six checks do not run Airflow callbacks or execute recovery.
They report the model action separately from the effective policy action.
Read [the evaluation guide](evals/README.md) for coverage and result definitions.

## Repository structure

| Path | Responsibility |
| --- | --- |
| `app/agents/` | Agent definitions, prompts, context assembly, and bounded evidence tools. |
| `app/workflows/` | Event processing, resolution planning, execution, and recovery checks. |
| `app/domain/` | Data models and pipeline policy. |
| `app/integrations/` | Airflow, catalog, history, and model provider access. |
| `app/storage/` | Incidents, investigations, jobs, approvals, operations, and budget records. |
| `app/observability/` | Trace export and credential removal. |
| `app/static/` | Incident dashboard. |
| `airflow/` | Local Airflow stack and pipeline definitions. |
| `mock_data/` | Assignment catalog and sample history. |
| `scripts/` | Local setup, demo commands, and evaluation. |
| `tests/` | API, workflow, storage, model, and dashboard tests. |

## Operations and troubleshooting

| Command | Purpose |
| --- | --- |
| `make logs` | Read recent application and scheduler logs. |
| `make compose-check` | Validate Compose configuration and show service states. |
| `make stop` | Stop the stack and keep its volumes. |
| `make help` | List the available commands. |

A native retry status means that Airflow still controls the task's retry cycle.
The agent can start after retry exhaustion.
A stopped investigation includes its stop reason in the incident record.
Free-provider HTTP 429 responses and timeouts can prevent an assessment.
A provider response with multiple tool calls also stops the investigation under the current guard.

The permitted executable repair changes `web_analytics_user_column` and reruns selected tasks.
Other code repairs require manual work.
Task recovery does not establish source completeness or external dashboard refresh.
The demo conflict guard checks the latest 500 incidents.
A recovered incident can retain a plan status of `executing`.
Use its stored verification result to inspect the recovery outcome.

Live acceptance for all six scenarios remains incomplete.
The latest six model checks stopped on HTTP 429 responses.
The accelerated retry path and updated Phoenix wait still need a new live callback check.

## Further reading

- Read [the local setup guide](docs/local-testing.md) for existing-stack configuration.
- Use [the manual test checklist](docs/manual-testing.md) for dashboard and recovery checks.
- Read [the demo command guide](docs/implementation/handoffs/demo-commands.md) for scenario controls.
- Read [the investigation contract](docs/implementation/agent-investigation-contract.md) for the agreed agent behavior.
- The [assignment responses](SUBMISSION.md) are under review.
