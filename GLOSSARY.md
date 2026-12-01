# Pipeline triage

This glossary defines the terms for pipeline incident assessment and resolution.

## Language

**Pipeline event**:
An observation about the execution or output of a pipeline run.

**Failure event**:
A **Pipeline event** that reports a failed task attempt. The task can have retries available.
_Avoid_: Failed pipeline, when only one task attempt has failed

**Triage decision**:
An assessment of a **Pipeline event** that recommends `retry`, `skip`, or `escalate` and gives a reason.
_Avoid_: Completed repair

**Resolution**:
The investigation of a live pipeline failure and the application of a permitted response.
_Avoid_: Triage decision

**Triage agent**:
An agent that assesses a **Pipeline event** and produces an initial **Triage decision**.

**Resolution agent**:
An agent that investigates a live pipeline incident and prepares a recovery plan.
It controls approved execution and checks the recovery result.

**Native retry**:
A new task execution attempt that the pipeline scheduler starts under the task's retry policy.

**Attempt history**:
A record of task execution attempts and their outcomes within one pipeline run.

**Action target**:
The identified pipeline execution to which a proposed operation applies.

**Recovery plan**:
A proposed set of operations to recover an identified pipeline task or run.
