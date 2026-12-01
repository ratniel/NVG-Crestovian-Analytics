# Pipeline triage agent requirements

This file records the requested capabilities. It does not record completed implementation.

## Requested capabilities

1. Provide a log-reading tool for the main agent. Accept a line count, such as `3`, `5`, or `7`. Read several logs in one call. Permit further reads of a selected log.
2. Provide an incident classifier. Use logs and pipeline notes to select `retry`, `skip`, or `escalate`.
3. Track token use for each model call and incident. Estimate cost when model prices are available. Decide the storage format later. CSV and TSV remain options.
4. Use Arize Phoenix for traceability. Record input context, model calls, tool calls, outputs, and actions for each agent.
5. Use separate services for the triage and resolution agents.
6. Provide a live incident dashboard. Show the current incident, agent activity, agent communication, and task history. Permit human approval or rejection of proposed actions.
7. Create an evaluation dataset for core behavior and edge cases. Include expected decisions, supporting evidence, and prohibited actions.
8. Record every failed task attempt, including native retry attempts. Handle failures with native retries remaining through deterministic code. Call `POST /triage` after native retries are exhausted. Preserve immediate policy escalation through code.
9. Supply prior attempt history when an exhausted failure reaches triage. Preserve that history in the resolution handoff. Keep task attempts separate from queue delivery attempts.
10. Let the reviewer save the triage result and resolution plan without execution. Limit MVP execution to approved live Airflow settings and task reruns. Leave code changes and pull requests to a human.

## Assignment requirements

- Keep `POST /triage` and `POST /resolve`.
- Support `retry`, `skip`, and `escalate` as terminal decisions.
- Connect `/resolve` to the live Airflow system.
- Keep LLM spending within the $3 daily limit.
- Permit later support for `stream_consumer` without restructuring the investigation workflow.

See [README.md](README.md) for the assignment.

## Proposed safeguards for evaluation

- Identify the run, task, and attempt before an action.
- Check pipeline policy before a retry.
- Treat `skip` as no remedial write for the incident. Do not disable the pipeline or cancel Airflow retries.
- Limit log characters and total tool output as well as line count.
- Request more evidence when a short log section is insufficient.
- Prevent duplicate actions. Check current task state before a write.
- Keep approval state. Do not execute a rejected or pending action.
- Remove credentials before model calls and trace storage.

The [evaluation specifications](evals/README.md) define the proposed outcomes in detail.
