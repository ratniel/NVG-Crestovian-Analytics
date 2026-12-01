# Demo commands

Date: 1 December 2026.

Run `make run` to build and start local services.
Run `make demo-prepare` to check service readiness.
This command does not start, rebuild, recreate, restart, or stop services.
It does not seed history or reset scenario state.

Run `make demo` for one real web configuration failure through Airflow.
The command creates a fresh DAG run and follows its native retries and callback.
It waits for stored agent results and verifies Phoenix spans for the incident.
Set `SCENARIO` to one of `crm_sync`, `market_feed_legacy`, `risk_scores`, `revenue_daily`, `web_analytics`, or `report_export` to select another case.
Run `make demo-live` as an alias for `make demo`.

Run `make demo RETRIES=0` for a fast demo.
This option caps retries for the new task instance only.
The task makes one attempt and keeps the supplied failure callback.
The command reports the configured and effective retry counts.
This run does not check the full native retry policy.

Native retry delays remain enabled.
The command leaves any plan for human review.
It does not approve a plan or execute recovery.
The plan guard checks the latest 500 incidents.
The guard can miss an older active plan when history exceeds 500 records.
The web demo uses the shared Airflow Variable `web_analytics_user_column`.
An unresolved plan for this Variable blocks another web demo, even when it uses a new run ID.
Resolve the plan through human review before you run another web demo.

Run `make demo-verify-six` for six actual-model checks.
The command uses the configured `openrouter/free` model and the shared budget.
It uses controlled sample evidence. It does not run Airflow or test callbacks.
Each JSON line shows the model action, effective policy action, expected action, and record IDs.
It marks a case as blocked when no actual model assessment completes.
It marks a case as failed when the model or effective action is wrong.

Run `make eval` for the offline sample check. The provider is mocked.
This check does not test Airflow callbacks, a live model, or recovery.

The live command stages only the selected failure state.
The web case sets `web_analytics_user_column` to `user_uuid` before the run.
The command keeps prior incidents, traces, approval records, and budget records.

Phoenix uses the `pipeline-triage` project.
Filter on `attributes["incident"]["id"]` with the printed incident ID.

Actual-model checks and real callback checks are separate results.
The live mode runs one real callback case at a time.

## 1 December 2026 acceptance record

The controlled actual-model check passed for CRM, the retired market feed, risk scores, and revenue corruption.
The web configuration and report zero-output checks stopped after provider workflow timeouts.
These two checks remain blocked.

| Scenario | Model action | Policy action | Expected | Result | Resolution result | Incident / investigation / assessment / call | Phoenix |
| --- | --- | --- | --- | --- | --- | --- | --- |
| CRM timeout | retry | retry | retry | Passed | No remedial write | `31065d9a-6de3-44e6-bb77-bc2195b468c5` / `3456a4dc608245088b8cb36e3bb0bb66` / `d5c576af9b394560a79806c18abb1def` / `c0d2112b7ffa4cf1af21a82213e9f662` | 0 spans |
| Retired market feed | skip | skip | skip | Passed | No action | `481b091b-c8b3-40b7-9f71-d05213846b03` / `1394b563561c4c6589e150de0e28c442` / `a1d5d06e83a743efa82bae4bd0cab116` / `fb0a00edd7304f70bf27e1e4cc1620f0` | 0 spans |
| Risk outage | escalate | escalate | escalate | Passed | Manual review | `d1e192a4-815b-4fb3-84f8-7bacfe47ea1a` / `4f6e846621474c08aa520bcd0e9e996a` / `bdaf20ab72fc4f16964fb75c025605e2` / `e86804cbf12340f1a0e8a7bc431c26ae` | 0 spans |
| Revenue corruption | escalate | escalate | escalate | Passed | Manual review | `1b2f7c5e-6336-4042-91cd-a8a0f087a9f0` / `f8cfd3bea5a04934b9325a26efa98d5b` / `35199a69622c4d7db0417ea56163d9cd` / `09477266997448a0bf939f3b52256fbf` | 0 spans |
| Web column mismatch | stopped; fallback was escalate | escalate | escalate | Blocked | Manual review; no plan | `497cffb7-4c0a-4b96-9e99-b03942e14432` / `9d97e8132f39406dbaa4d3c2e8475bd3` / `18d09442e44c4076afc4898cb3389850` / `36736d331e0f4c348a43f310ec1b3769` | 0 spans |
| Report zero output | stopped; fallback was escalate | escalate | escalate | Blocked | Manual review; no plan | `4f325651-0f8d-42e6-8e7a-34fcb111a075` / `24ed2f7be8fb4561886dcd7cd92c7bb4` / `19b427111154466bae168b1a143fea2f` / `60e7f1c9e2b04282a3326fb70fd57215` | 0 spans |

These six checks used sample evidence in a host test client.
They did not export spans to Phoenix.
The zero span count does not describe the Docker callback run below.

The real web run was `manual__codex_demo_ab2d88f0a25f4fd1b1a7d599b5b848de`.
Airflow failed `aggregate_metrics` on observed try 4 after three native retries.
The callback stored incident `c3b1b2f1-5de5-4a5b-8f2b-498edec75d2d`.
Triage investigation `7bd6dc6a7e1f4178b39a7faf2303bae0` stopped with assessment `0dd4916938124479bf04b92c9983dc55`.
The provider returned two tool calls in one response. The agent rejected that response under the then-current guard.
No resolution assessment or plan was created.
The incident has two model calls. Phoenix has three spans for this incident and both call IDs.
The web Variable remains `user_uuid` for review. No plan was approved or executed.
The captured command used the earlier wait logic and exited before triage was stored.
The current wait guard treats this stopped investigation as a failed demo.
