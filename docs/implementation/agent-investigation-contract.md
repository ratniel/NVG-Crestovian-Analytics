# Agent investigation implementation contract

Prepared on 30 November 2026.

## Status and authority

This contract consolidates the decisions made with the user.
It specifies approved behavior.
Use `SUBMISSION.md` and the handoff records for implemented behavior and verified results.
The [decision map](../wayfinder/issues/agent-investigation-map.md) links the discussion records.
The [approved directory structure](agent-directory-structure.md) identifies the module responsibilities and migration order.

This contract supersedes earlier conflicting investigation defaults.
The user authorized writing `SUBMISSION.md` on 1 December 2026.
The submission must distinguish implemented behavior from verified acceptance results.
Use three model requests for triage and five for resolution.
Save triage output before background delegation.
Hide triage conclusions throughout resolution.
Keep the existing approval and execution safeguards from [the MVP brief](../wayfinder/implementation-brief.md).

The user authorized changing the earlier root `agents/` placement.
Agent code will belong under `app/agents/`.
The user approved the full application package layout in [the directory structure](agent-directory-structure.md).
This approval applies to application implementation code only.

The user requires the supplied Airflow directory and pipeline definitions to remain unchanged.
Treat `airflow/` and supplied `mock_data/` fixtures as read-only.
Do not move their files or edit the DAGs, callbacks, bootstrap code, SQL, or Compose configuration.
The package migration applies to application implementation code only.
Add brief docstrings or comments for crucial responsibilities and non-obvious reasons.

## Workflow

1. Capture the original observation and exact target when available.
2. Store the observation under an incident ID.
3. Check current state and native retry policy in Python.
4. Let Airflow control native retries.
5. Start triage after retry exhaustion when investigation is permitted.
6. Preserve immediate policy escalation where required.
7. Assemble the factual context before the first model request.
8. Store the triage assessment and its evidence.
9. Read the optional `investigation_question` from that final output.
10. Queue background resolution when a permitted question exists.
11. Assemble independent resolution context under the same incident ID.
12. Store the resolution assessment and any validated recovery plan.
13. Send executable plans to human review.
14. Execute the stored plan version only after its approval.
15. Verify recovery through Python reads.

Public `POST /triage` returns an assessment without automatic resolution.
Direct `POST /resolve` works without earlier triage.
Background resolution does not resume the triage model.
Model calls do not execute remedial writes.

## Identity and durable records

| Identifier | Meaning |
| --- | --- |
| `event_id` | One captured observation. Duplicate delivery does not create a new observation. |
| `incident_id` | The shared incident identity across agents, plans, operations, and Phoenix. |
| `investigation_id` | One agent investigation and its request allowance. |
| `request_id` | The idempotency key for a resolution request. Retransmission reuses this key. |
| `call_id` | One provider request, its charge, and its model span. |
| `assessment_id` | One stored final assessment or stopped-investigation result. |
| `plan_id` and `version` | The exact stored plan shown to the reviewer. |
| `operation_id` | One operation in that plan. |

These additional field names are the proposed implementation schema.
Preserve existing required API fields during migration.
A new investigation does not create another incident for the same selected target.
A new DAG run remains a different execution target.

Link an assessment to its investigation and originating model call when one exists.
Link Python policy adjustments to the original assessment and the applied policy reason.
A failure before any provider response has no originating model decision.
Do not fabricate a model call for a Python-only result.

## Initial context

Python assembles the context once for each investigation.
Include one affected pipeline, not the full fleet.
Do not duplicate a fact across context sections.

| Section | Triage | Resolution |
| --- | --- | --- |
| Identity | Incident, investigation, agent, and exact target | Same incident; separate investigation |
| Catalog | Full affected entry, including notes and business policy | Same affected entry |
| Original observation | Error, time, status, and available output measurements | Preserve the original observation |
| Attempt history | Captured attempts for this task and run | Preserve the same attempt history |
| Prior run history | Up to seven earlier completed runs | Preserve relevant earlier run history |
| Airflow state | Fresh compact run and task state when target is known | Refresh state before investigation |
| Remaining allowance | Current model requests and evidence calls | Resolution's own remaining allowance |
| Configuration | Not preloaded | Permitted values for the affected pipeline |
| Gathered evidence | Initial evidence plus later tool results | Reuse factual evidence gathered by triage |
| Investigation question | Optional final output | Neutral question when supplied |
| Reviewer feedback | Not required | Include for a reviewer-requested new approach |
| Previous resolution | Not required | Include prior plan, status, and actual operation results for a new approach |

Each evidence item carries these fields:

| Field | Rule |
| --- | --- |
| `reference` | Stable reference registered for citation by this investigation. |
| `source` | Identify the caller, catalog, stored event, Airflow read, or other permitted source. |
| `observed_at` | Observation time when available. Unknown is explicit. |
| `available` | Whether the requested evidence was obtained. |
| `authority` | Distinguish a reported claim from a verified observation. |
| `data` | Bounded factual content. |
| `truncated` | State whether content was omitted. |
| `error` | Sanitized read failure when unavailable. |

Initial evidence can support the final assessment without another tool call.
Preserve conflicting observations with their source and time.
Use the fresh observation for current execution state.
Do not erase the original failure because the state later changed.

### Airflow state

Include the run status and the affected task's current state and attempt.
Include known native retry status and applicable retry settings.
Include a compact task-state list and dependency edges for the run.
Identify observation time and any incomplete collection.
Do not send raw API responses by default.
Do not infer zero retries from an unavailable retry count.

An absent exact target prevents live target reads.
Do not attach an arbitrary latest run to a short or ambiguous request.
Mark unavailable live evidence explicitly.
Label sample history as sample data.
Keep future history beyond the observation time outside the original-failure comparison.

### Resolution independence

Build resolution model input from explicit permitted fields.
Do not serialize the complete incident record into model context.
Exclude triage's selected action, reasoning, confidence, and inferred cause.
Do not expose those fields through a resolution tool.
Also exclude them from nested plans, metadata, and previous resolution records.
Store them for the reviewer and audit history.

The investigation question can identify an observed symptom.
It must not assume a cause or prescribe a tool.
Factual evidence remains available without an extra summary per item.

### Configuration

Only resolution receives permitted configuration values automatically.
The current permitted setting is `web_analytics_user_column` for `web_analytics`.
Include its existence, stored value, and effective value.
Do not include this setting for unrelated pipelines.
New settings require an explicit allowlist and an output limit.
Keep credentials outside all model input and observability data.

## Tool contract

| Capability | Triage | Resolution |
| --- | --- | --- |
| Bounded task logs | Allowed | Allowed |
| Refresh relevant state or history | Allowed | Allowed |
| Catalog reads when required | Allowed | Allowed |
| DAG and task source | Not exposed | Allowed |
| Permitted configuration refresh | Not exposed | Allowed |
| Read-only table schema | Not exposed | Allowed |
| Final `record_assessment` | Allowed | Allowed |
| Remedial writes | Not exposed | Not exposed |

Use supplied evidence before requesting more.
Select a read only when its result can change the assessment.
Expose one tool call per model response.
Remove the evidence batch tool from the model's tool list.
Do not depend only on prompt instructions for tool permissions or call counts.
Reject unsupported tool requests without executing them.
Keep the rejected request visible in activity records.
It still consumes the provider request that produced it.

Keep log line counts of 3, 5, and 7.
Return task, attempt, returned position, and continuation information.
State what is omitted when known.
Do not invent an omitted line count.
Support later sections where the source permits continuation.
A larger excerpt and a later excerpt have different purposes.

Permit one retry for a temporary evidence-read failure within the existing allowance.
Do not retry unchanged permission errors, unsupported reads, or missing records.
Initial context assembly failures do not consume model tool calls.
Do not permit an unbounded code retry loop during context assembly.

Use a common failure envelope for initial reads and tool reads.
Include source, availability, error type, sanitized message, and observation time.
Keep evidence-read errors separate from the pipeline failure.
An unavailable item blocks only decisions that require it.
A shortened excerpt does not automatically invalidate the facts visible within it.
It cannot establish facts that depend on omitted content.

### Size defaults for implementation

Retain the existing 4,000-character source and log content bounds initially.
Retain the existing 6,000-character evidence-envelope bound initially.
Measure the full serialized provider request against its byte limit.
That measurement includes prompts, tool schemas, initial context, and previous results.
These are engineering defaults, not newly approved product limits.
Record any required change with its measured reason.

Do not silently remove earlier evidence to fit another call.
Keep complete records in storage while returning bounded model excerpts.
If an essential request cannot fit, report a stopped investigation with the reason.
No extra model call is allowed solely to summarize context.

## Model and cost limits

| Agent | Total provider requests | Maximum investigation reads before finalization |
| --- | ---: | ---: |
| Triage | 3 | 2 |
| Resolution | 5 | 4 |

Each total includes the final assessment request.
Agents can finish earlier.
Do not require separate reasoning-only requests.
Expose only `record_assessment` on the final permitted request.
Preserve previous evidence and conversation state for that request.
Include the actual remaining allowance initially and after every tool result.

Track usage by investigation, not only by incident and agent.
Duplicate delivery does not reset usage.
A reviewer-confirmed new resolution gets a new allowance of five requests.
Both agents and all investigations share the $3 UTC-day budget.
Retain cost reservations when usage is unknown.
Keep formatting, failed provider attempts, and any provider retries in the same accounting.
Do not bypass the ledger with another schema or a silent model fallback.

Keep the current timeout and token bounds unless implementation evidence requires a documented change.
Use one settings definition for each limit.
Remove conflicting copies of the previous four-request configuration.

## Final outputs

Keep model assessments separate from plan preparation and execution results.
Retain existing public response compatibility while adding the required identities and status.

| Field | Requirement |
| --- | --- |
| `incident_id`, `investigation_id`, `assessment_id` | Identify the stored result. |
| `agent` and `target` | Identify who assessed which execution. |
| `investigation_status` | Distinguish completed assessment from stopped investigation. |
| `action` | `retry`, `skip`, or `escalate`. |
| `reasoning` | Short explanation of decision, evidence, uncertainty, and next step. |
| `confidence` | Strength of support for the selected decision. |
| `cause` | Established or suspected cause, with uncertainty stated. |
| `evidence_refs` | Registered evidence used by the assessment. |
| `missing_evidence` | Essential gaps that affect the decision. |
| `investigation_question` | Optional triage question for permitted background delegation. |
| `stop_reason` | Sanitized reason when investigation stops. |

Triage reasoning has at most three sentences.
Resolution reasoning has at most five sentences.
Each sentence has at most 12 words.
Keep references and operation details in structured fields.
Validate these constraints without an extra model request.
Do not truncate reasoning into an inaccurate claim.
If no valid assessment is produced, report `Investigation stopped` and its reason.
Keep any compatibility escalation distinguishable from a completed diagnostic escalation.

Use high confidence when verified evidence and policy clearly support the decision.
Use medium confidence when relevant uncertainty remains despite support.
Use low confidence when essential questions remain and evidence is weak or conflicting.
Decision confidence does not require certainty about the root cause.

Triage can recommend retry from a supported temporary-failure pattern.
An executable plan requires current evidence of repair or upstream recovery.
Skip means no remedial write for this incident.
It does not cancel native retries or disable the pipeline.
Keep mandatory policy in Python.
Store model output and any policy-adjusted result separately.

## Delegation and repeated requests

Save triage's final result before requesting resolution.
Use its optional question to initiate background delegation through Python.
Permit configuration, schema, and source-code investigation questions.
Keep direct resolution available for other supported recovery assessments.
Do not add another triage model request before or after resolution.
Resolution answers its question and produces an independent stored assessment.

An automatic duplicate returns the existing investigation or result and its status.
It must not create another provider sequence or replace a reviewable plan.
Use a durable request identity before calling the provider.
Serialize duplicate claims in PostgreSQL.

A reviewer can select `Resolve again` for an unapproved plan.
Show confirmation before rejecting the plan and requesting another approach.
Accept an optional explanation.
Keep previous plans and operation outcomes.
The new approach can reach the same supported repair.
Do not invent a different repair solely because the reviewer requested another approach.

Show `Investigating…`, `Executing…`, or `Verifying…` during active work.
Prevent duplicate requests while work remains active.
Show `Awaiting approval` when a plan needs review.
Show the completed result or stopped reason when work ends.

## Approval and execution

Return a structured plan with exact operations and targets.
Identify expected old values, proposed new values, evidence, and verification requirements.
Keep `proposed_action` separate from pending-approval response state.
Do not report pending work as completed remediation.
Preserve valid skip results instead of converting every result into approval-required escalation.

Existing Python functions execute approved parameters.
The model does not generate executable scripts for this MVP.
The current implemented repair is the permitted web-analytics Variable change and selected task recovery.
Do not claim that arbitrary failures have executable repairs.
Unsupported repairs need manual instructions or additional evidence.
Code changes, new scripts, and database schema writes remain manual.

Preserve exact-plan approval, expiry, precondition checks, and durable operation records.
Preserve successful tasks outside the approved set.
Do not repeat an uncertain write without reconciliation.
Post-approval execution and verification use zero model requests.
An accepted API request does not prove recovery.
A task success alone does not prove source completeness or dashboard refresh.

## Phoenix and incident inspection

The incident ID is the primary lookup key across the dashboard and Phoenix.
Set `session.id` and `incident.id` on every incident-related span.
Include `investigation.id`, agent name, and phase where applicable.
Include `call_id` on each model span and its database record.
Store trace and span identifiers for navigation from the application.
Use a supported Phoenix lookup path. Do not invent a filter URL.

Capture sanitized model input and returned output for each provider request.
Capture tool names, arguments, bounded results, errors, and evidence references.
Capture initial-context assembly, delegation, final assessment, approval, execution, and verification activity.
Keep actual tool results distinguishable from model explanations.
Show both agents' final decisions without exposing triage conclusions to resolution.

Capture prompt, completion, total, cached, and reasoning token counts when reported.
Record model, provider, pricing source, actual cost, and reserved maximum cost.
Mark missing usage and unknown charges explicitly.
A reservation is not an actual charge.
A model request containing a tool call remains a model request with its own usage.
Do not assign an LLM charge to Python-only execution.

Expose concise evidence explanations and provider-supplied reasoning summaries when available.
Do not require private chain-of-thought or assume all providers expose readable thinking.
Do not store raw private reasoning as a new application requirement.
Reasoning token counts can exist without readable reasoning text.
Never put credentials in spans, usage records, or dashboard data.

## Acceptance

| Scenario | Required result |
| --- | --- |
| CRM timeout | Use supplied history and attempts. Separate retry recommendation from proof of current recovery. |
| Retired feed | Skip from authoritative retirement policy. Do not make unnecessary investigation reads. |
| Persistent risk outage | Apply deadline and impact policy. Escalate when timely recovery cannot be established. |
| Revenue corruption | Escalate without a remedial retry. |
| Web configuration mismatch | Compare permitted configuration with schema. Produce a reviewable repair when verified. |
| Zero-output export | Investigate completeness. Do not equate task success with complete output. Apply deadline policy. |

Also check unfamiliar names, changed evidence, conflicting observations, and missing optional evidence.
Keep expected answers and scenario control tables outside model context.
Test duplicate delivery, confirmed new investigations, call caps, final-request restriction, and hidden triage conclusions.
Test statement-length validation and stopped-investigation reporting.
Test source and schema permissions and targeted log continuation.
Test that complete request sizes remain within the configured bound.

Use the already agreed HTTP, runner, worker, and adapter test interfaces.
Apply TDD for implementation tickets.
Keep provider substitutes separate from live model checks.
Use PostgreSQL for transaction and concurrency behavior.

Demonstrate one live callback-to-recovery flow.
The human reviewer must approve the exact displayed plan version.
Show both agent outputs and Phoenix activity using the same incident ID.
Show verified task, run, and available output results.
Report blocked checks explicitly.
Complete `SUBMISSION.md` with actual results and limitations.

## Implementation checklist

- [ ] Create a new `codex/` branch from the current reviewed checkout.
- [ ] Inventory existing changes and preserve unrelated work.
- [ ] Move modules according to the approved directory structure.
- [ ] Update imports, package resources, Docker copies, and startup paths.
- [ ] Add investigation identities and additive database migrations.
- [ ] Preserve existing incidents, plans, approvals, and budget charges.
- [ ] Build and register factual initial context for both agents.
- [ ] Filter conclusions from every resolution model-input path.
- [ ] Preserve the original failure during resolution normalization.
- [ ] Implement per-investigation limits and final-request tool restriction.
- [ ] Remove batch and unauthorized tools from each agent's schema.
- [ ] Implement bounded continuation and classified read failures.
- [ ] Save triage output before idempotent background resolution dispatch.
- [ ] Implement reviewer confirmation, feedback, and new investigation requests.
- [ ] Separate raw assessments, policy decisions, plans, and execution outcomes.
- [ ] Preserve approval-controlled Python execution and verification.
- [ ] Add incident, investigation, call, and trace navigation.
- [ ] Update the dashboard states and both agents' output views.
- [ ] Update prompts for the actual input and tool contracts.
- [ ] Run the agreed interface checks and all six scenario checks.
- [ ] Run the live model and human-approved recovery demonstration.
- [ ] Preserve verified results and limitations for the later submission.
- [ ] Complete the submission only after the user authorizes writing it.

## Writing review

The official ASD-STE100 PDF and FAQ returned HTTP 403 during this work.
This document uses short sentences and consistent technical names.
It has not had a complete vocabulary and rule review.
It does not claim full ASD-STE100 conformity.
