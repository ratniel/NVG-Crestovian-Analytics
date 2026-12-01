# Evaluate decisions and workflow controls

Run commands from the repository root.
Use the dependencies in `uv.lock`.
Use a running PostgreSQL service for storage checks.

## Offline checks

```sh
make eval
```

This command checks nine selected API cases and eight operational stage tests.
The selected cases cover retirement, corruption, deadlines, zero output, unknown pipelines, unknown types, and invalid input.
Valid inputs pass through a mocked model tool cycle.
Python policy can adjust the mock assessment.
The invalid retry count returns HTTP 422 without a model request.
These checks validate application behavior. They do not measure real model accuracy.
The checks require zero remedial operations for the selected API cases.

The stage tests cover evidence, pending approval, approved test execution, recovery, and budget concurrency.
External service substitutes supply model and Airflow responses.
Synthetic reviewers approve test plans in isolated PostgreSQL schemas.
No test approves a live plan or changes live Airflow state.

The command uses `TEST_DATABASE_URL`.
The default is `postgresql://airflow:airflow@localhost:5432/airflow`.
It creates a unique `test_evaluation_*` schema and removes it after the checks.
Stage tests use their own unique test schemas.
The command does not start services or contact a live model.

To save the JSON report, use this command.

```sh
uv run --env-file .env python -m scripts.evaluate --offline --output /private/tmp/pipeline-evaluation.json
```

Exit code `0` means that all selected checks passed.
Exit code `1` means that a check failed or could not complete.
The report lists unsupported dataset cases separately.
Run `make test` for the full Python suite.

## Optional model checks

```sh
uv run --env-file .env python -m scripts.evaluate --model --output /private/tmp/pipeline-model-evaluation.json
```

This mode sends D01 and E12 through public `POST /triage` and the configured model.
It expects `retry` for the transient CRM sample and `escalate` for the uncertain report upload.
Expected labels remain outside model input.
Sample evidence has no write method and does not establish live evidence access.
Inspect the model action and effective policy action separately.
A stopped investigation or provider error does not count as a correct model result.
The action score does not check every explanation or evidence requirement.

Set `LLM_API_KEY`, `LLM_BASE_URL`, `LLM_MODEL`, and `DATABASE_URL` in `.env` first.
Use the runtime `DATABASE_SCHEMA`, with default `pipeline_app`.
This mode shares the runtime budget ledger and preserves incident records.
Do not select a separate schema to bypass the budget.
Triage permits three model requests and two evidence reads.
Resolution permits five model requests and four evidence reads.
Each agent reserves its final request for assessment.
The configured investigation timeout is 120 seconds by default.
Unknown usage retains its budget reservation.

## Six scenarios and real callbacks

Run `make demo-verify-six` for six controlled actual-model cases.
This command does not run Airflow callbacks or execute recovery.
Run `make demo` for one fresh Airflow run through real callbacks and running services.
The live demo leaves recovery plans for human approval.
See [the demo handoff](../docs/implementation/handoffs/demo-commands.md) for results and limits.
The current record does not establish all-six live acceptance.

## Dataset limits

[cases.json](cases.json) contains 41 sample inputs and independent expected results.
A dataset case can specify behavior beyond the mode that scores it.
A recommendation of `retry` does not approve or execute a write.
Source completeness and external dashboard refresh need independent evidence.
`eval_scenario_state` controls scenarios. It is not decision evidence.
