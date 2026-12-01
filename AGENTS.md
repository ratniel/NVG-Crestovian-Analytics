# Repository instructions

## Agent files

Put agent code in `app/agents/`.
Use `app/agents/triage_agent.py` for the triage agent.
Use `app/agents/resolve_agent.py` for the resolution agent.
Keep one agent in each module.
Put each agent prompt in a separate file in `app/agents/prompts/`.
Put shared agent tools in `app/agents/tools.py`.
Do not create a tools directory unless the shared file becomes too large to understand.
Put model context assembly in `app/agents/context.py`.
Put the bounded LlamaIndex interaction in `app/agents/runtime.py`.
Keep agent definitions separate from workflow coordination.

Keep HTTP routes, storage, policy checks, and execution code outside the agent modules.
Share these functions between services.
Agents can propose actions.
Python code must control approval and execution.

## Code quality

Treat the supplied `airflow/` code and pipeline definitions as read-only.
Keep supplied `mock_data/` fixtures unchanged.
Do not move or change DAGs, callbacks, bootstrap scripts, SQL fixtures, or Compose configuration.

Write code that a person can read and debug.
Use one processing step per line.
Use names that describe the data or action.
Keep functions small and keep related code together.
Use explicit inputs, outputs, and error handling.
Do not add abstractions for work outside the agreed scope.

Keep each policy condition in one place.
Reuse an existing function for the same task.
Do not copy functions, conditions, or execution logic between agents.
Do not hide several operations in a single expression.
Add comments when the reason is not clear from the code.

Validate data at API, tool, and provider boundaries.
Keep credentials out of model input, traces, logs, and dashboard data.
Do not execute a remedial write without approval for the stored plan version.
Keep the exact action target and operation result in the incident record.

## Tests

Test behavior through the agreed public interfaces.
Use the TDD skill for implementation tickets.
Check a failed test before you add the code that makes it pass.
Keep sample-data tests separate from live Airflow and model checks.
Report checks that could not run.

## Documentation

Use ASD-STE100 Simplified Technical English for new or revised documentation.
Use the current official writing rules and dictionary.
Use short sentences and active voice.
Put one instruction in each sentence.
Use one consistent technical name for each thing.
Keep exact code identifiers, commands, and UI labels.
Apply the unslop skill to questions and documentation.
Do not claim full conformity without a vocabulary and rule review.

Use the [official ASD-STE100 reference](https://www.asd-ste100.org/assets/files/ASD-STE100_ISSUE9.pdf).
The [official FAQ](https://asd-ste100.org/STE_faq.html) identifies Issue 9 as the current issue.

## Implementation reference

Use `docs/wayfinder/implementation-brief.md` for the agreed MVP behavior.
Use `docs/implementation/agent-investigation-contract.md` for the revised investigation contract.
The revised contract takes precedence over earlier investigation defaults.
Use `docs/implementation/agent-directory-structure.md` for the approved application layout.
Use `docs/implementation/README.md` for implementation tickets and dependencies.
Keep the decision record when a constraint changes.
