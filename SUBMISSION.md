# Submission: Pipeline Triage Agent

A failure becomes a clear decision, a reviewable plan, and a recorded outcome.
The dashboard connects each stage to its evidence, model requests, and Phoenix traces through one incident ID.

## 1. Architecture Decisions

**How did you structure the agent(s)?**

This is a two-agent system. Triage and resolution each run as a separate LlamaIndex `FunctionAgent`.

Python stores Airflow callbacks in PostgreSQL and waits for native retries before routine triage. Triage reads evidence and records a `retry`, `skip`, or `escalate` decision. It can include an unanswered question about the failure, which Python passes to resolution.

Resolution receives factual evidence and that question. Python withholds triage's conclusion so resolution can form its own diagnosis and repair plan. Both agents use the same incident ID. Python validates the plan, requires human approval for its exact version, executes permitted operations, and checks recovery.

**What did you consider and reject?**

I rejected keyword-only diagnosis, one unrestricted agent, and automatic execution of generated scripts.
I also rejected sending every log and source file with every request.
Agents receive compact operational facts first and select bounded evidence reads when needed.
New pipeline types need their own policy and evidence adapter; unknown types escalate safely.

**Why this framework/library?**

I chose LlamaIndex because I was comfortable with it. Its existing model client and agent classes saved me from implementing those interfaces from scratch. I initially planned to use its workflows to control execution steps and context. With another framework, I would keep the same agent roles and Python approval checks.

## 2. Handling Ambiguity & Escalation

**How does your system decide when to escalate?**

Escalation combines the agent's assessment with Python rules. The agent examines the failure, attempt history, earlier runs, and catalog notes. Python requires escalation for corruption, critical deadline breaches, and unsupported policies. Unexplained zero output also requires escalation before the export cutoff. The prompt requires the agent to explain uncertainty and identify essential missing evidence.

**Walk through the ambiguous scenario.**

For `report_export`, task success with zero rows proves execution, not complete delivery.
The agent can compare catalog expectations, earlier runs, task states, and logs to investigate inactivity or missing input.
The implementation cannot independently prove source completeness, so unexplained zero output escalates before the cutoff.
After 08:00 UTC, catalog policy selects `skip` and leaves regeneration to the BI team.

## 3. Live Resolution Agent (`/resolve`)

**What tools did you give your agent?**

The resolver can read catalog entries, task logs, prior runs, attempts in the affected run, and Airflow task state. Resolution also has access to configuration, table schemas, and local DAG source to investigate repairs. All reads share incident-scope checks, credential redaction, evidence formatting, and read limits.

A separate assessment action returns a structured decision and ends the investigation within its five-request allowance. I excluded arbitrary script execution and direct DAG edits. Python executes permitted recovery operations after human approval of the stored plan version.

**How does the agent decide when it has enough information to act?**

The resolver uses the incident context to identify a possible cause and what it needs to confirm. It uses tools to check those facts and stops once the evidence supports a repair or explains why manual investigation is needed. If essential facts remain unknown, it reports the gap and escalates within its five-request limit.

**How does your agent handle a code bug vs. a transient failure?**

The agent tests possible causes against the available evidence.
For a Salesforce 504, logs and earlier successful retries can support a temporary-outage diagnosis.
For a missing column, it compares the query, schema, and configuration to identify the mismatch.
In our web case, `user_uuid` was the configured value while the table contained `user_id`; the approved configuration repair restored task execution.
Python requires evidence of a repair or current upstream recovery before permitting a rerun.

## 4. Production Gaps

**What corners did you cut under time pressure?**

I built and tested the system locally. I left out reviewer login, permissions for individual pipelines, and separate service accounts for evidence reads and approved recovery operations. I did not run production load tests, test a deployment with multiple worker instances, or validate database backup and restore.

The system checks task recovery, but does not independently confirm source completeness or delivery to downstream systems. I added dashboard and Phoenix inspection, but did not set up on-call alerts for stuck investigations, queue backlogs, or budget exhaustion. Time pressure also limited evaluation work on unfamiliar failures and repeated model runs.

**What would you add before shipping this to a real client?**

I would first add reviewer login, pipeline permissions, and separate service accounts to restrict who can approve and execute repairs. I would add source and destination checks to confirm that recovery restored the expected data. On-call alerts would notify operators when an investigation or recovery stalls. Before rollout, I would complete the live scenario checks and test provider failures, worker restarts, and database restoration to check how the system handles interruptions.

**How did you think about the $3/day cost constraint?**

I kept routine triage behind Airflow's native retries to avoid unnecessary model requests. Triage allows three requests and resolution allows five, including their final assessments. Both agents receive compact context and request additional evidence only when needed. A shared PostgreSQL ledger reserves the expected cost before each request and records actual usage afterward. If the budget tightened further, I would reduce investigation rounds and send unresolved incidents for manual review.

## 5. Evaluation

**What does your eval test?**

I created 41 cases covering API timeouts, exhausted retries, retired pipelines, data corruption, missed deadlines, SQL column errors, and zero output. The dataset also includes missing evidence, duplicate requests, and budget limits. Real-model checks run six selected scenarios and compare the model decision and final policy decision with the expected action. Separate workflow tests check approval, execution, recovery, and spending controls.

**What does your eval miss?**

The automatic score mainly checks the final action and whether the agent completed an assessment. It does not yet grade whether the agent selected useful tools, interpreted evidence correctly, or supported its explanation with facts. The dataset also has limited coverage of unfamiliar failures. For production, I would add incident traces reviewed by experienced data engineers and score both tool use and final answers against clear criteria. I would repeat cases to measure consistency and compare prompt or model changes.

**How would you define "correct" for the ambiguous events?**

An ambiguous case can have more than one acceptable action. Each action must follow the available evidence and the pipeline's operating policy. I would define acceptable final states for each case. I would count an outcome as correct only if the agent reaches an acceptable state, preserves data integrity, and uses safe, permitted operations. These states could include a recovered pipeline with the expected output, an intentional skip, or escalation when essential facts remain unknown. I would use observed outcomes to refine the expected answers over time.

## 6. Deployment Sketch

**How would you deploy this to GCP (or Azure, AWS)?**

I would deploy triage and resolution as separate containers on AKS so each can restart or scale independently. Both would use an LLM hosted through Azure Foundry. I would host the dashboard and public API separately so reviewers could request resolution during a triage service outage, and vice versa. OpenTelemetry would send incident traces to Azure Monitor Application Insights.

**What observability would you wire up?**

I would use OpenTelemetry to send agent traces to Azure Monitor Application Insights, linked by incident ID. I would track triage and resolution time, model and tool calls, token use, and cost per incident. Queue, native retry, and human approval waits would be measured separately. I would monitor service availability, container restarts, resource use, and queue backlogs. Alerts would cover provider errors, failed evidence reads, stalled investigations, and budget exhaustion.
