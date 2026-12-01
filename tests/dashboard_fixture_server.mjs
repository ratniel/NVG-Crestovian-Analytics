import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { extname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = resolve(fileURLToPath(new URL("..", import.meta.url)));
const run = "scheduled__2026-12-01T10:00:00+00:00";
const target = (task_id, observed_try_number, run_id = run) => ({
  airflow_instance: "fixture-airflow",
  dag_id: "web_analytics",
  run_id,
  task_id,
  map_index: -1,
  observed_try_number,
});
const events = (event_id, task_id, tryNumber, time, status, error) => [{
  event_id,
  timestamp: time,
  status,
  error_message: error,
  target: target(task_id, tryNumber),
  retry_count: 2,
  metadata: { source: "local dashboard fixture" },
}];

const plan = {
  plan_id: "fixture-plan-1",
  incident_id: "inc-plan-review",
  version: 3,
  status: "pending_approval",
  executable: true,
  proposed_action: "retry",
  recovery_basis: "verified_repair",
  reasoning: "The current schema exposes user_id. The configured column must match it.",
  target: target("aggregate_metrics", 3),
  missing_evidence: [],
  evidence_refs: ["schema:web_events", "configuration:web_analytics_user_column"],
  preconditions: {
    preserved_tasks: [{ target: target("extract_raw_events", 1), state: "success" }],
    verification_requirements: ["Verify aggregate_metrics succeeds.", "Verify write_summary succeeds."],
  },
  operations: [
    { operation_id: "set-user-column", kind: "set_variable", target: target("aggregate_metrics", 3), setting_key: "web_analytics_user_column", setting_exists: true, expected_value: "user_uuid", new_value: "user_id", description: "Use the column name exposed by the current source schema." },
    { operation_id: "rerun-aggregate", kind: "rerun_task", target: target("aggregate_metrics", 3), expected_state: "failed", description: "Rerun the failed aggregation task." },
    { operation_id: "rerun-summary", kind: "rerun_task", target: target("write_summary", 0), expected_state: "upstream_failed", description: "Rerun the downstream summary after aggregation." },
  ],
};

const incidents = [
  {
    incident_id: "inc-active-resolution",
    status: "investigating",
    reason: "Column user_uuid is missing from the source query.",
    target: target("aggregate_metrics", 3),
    triage: {
      action: "retry",
      confidence: "high",
      reasoning: "The source schema changed after the query update. The current schema exposes user_id.",
      investigation_question: "Can the aggregation recover after the configured column is updated?",
      evidence_refs: ["event:web-101", "history:web-analytics"],
      missing_evidence: [],
      investigation_id: "triage-fixture-1",
      assessment_id: "assessment-triage-1",
      investigation_status: "completed",
    },
    resolution: { investigation_status: "active", investigation_id: "resolution-fixture-1" },
    events: events("web-101", "aggregate_metrics", 3, "2026-12-01T10:42:18Z", "failed", "Column user_uuid is missing from the source query."),
    activity: [],
    plans: [],
    operations: [],
    model_calls: [],
    agent_usage: { triage: { model_requests: 2, tool_calls: 1 }, resolve: { model_requests: 2, tool_calls: 1 } },
    phoenix_url: "http://localhost:6006/",
  },
  {
    incident_id: "inc-plan-review",
    status: "pending_approval",
    reason: "Column user_uuid is missing from the source query.",
    target: target("aggregate_metrics", 3),
    triage: {
      action: "retry",
      confidence: "high",
      reasoning: "The current schema exposes user_id. The configuration still names user_uuid.",
      evidence_refs: ["schema:web_events", "configuration:web_analytics_user_column"],
      missing_evidence: [],
    },
    resolution: {
      action: "retry",
      proposed_action: "retry",
      confidence: "high",
      reasoning: "The source schema exposes user_id. Updating the configured column restores the expected query input.",
      answer: "Yes. The selected task can recover after the configuration matches the source schema.",
      evidence_refs: ["schema:web_events", "configuration:web_analytics_user_column"],
      missing_evidence: [],
      investigation_status: "completed",
      investigation_id: "resolution-fixture-2",
    },
    events: events("web-102", "aggregate_metrics", 3, "2026-12-01T10:36:10Z", "failed", "Column user_uuid is missing from the source query."),
    activity: [{
      kind: "resolution_plan_assessment",
      plan_id: "fixture-plan-1",
      version: 3,
      assessment_id: "assessment-resolution-2",
    }],
    plans: [plan],
    operations: [],
    model_calls: [],
    agent_usage: { triage: { model_requests: 2, tool_calls: 1 }, resolve: { model_requests: 3, tool_calls: 2 } },
    phoenix_url: "http://localhost:6006/",
  },
  {
    incident_id: "inc-approved",
    status: "verifying",
    target: target("aggregate_metrics", 3, "scheduled__2026-12-01T09:00:00+00:00"),
    events: events("web-103", "aggregate_metrics", 3, "2026-12-01T09:21:00Z", "failed", "Column user_uuid is missing from the source query."),
    activity: [], plans: [], operations: [], model_calls: [], agent_usage: {},
  },
  {
    incident_id: "inc-confirmed",
    status: "resolved",
    verification_status: "task_recovery_observed",
    verification_result: { aggregate_metrics: "success", write_summary: "success" },
    resolution: {
      action: "retry",
      proposed_action: "retry",
      confidence: "high",
      reasoning: "The configured column matched the current schema.",
      assessment_id: "assessment-confirmed-1",
      investigation_id: "resolution-confirmed-1",
      investigation_status: "completed",
      evidence_refs: ["schema:web_events", "configuration:web_analytics_user_column"],
    },
    target: target("aggregate_metrics", 3, "scheduled__2026-12-01T08:00:00+00:00"),
    events: events("web-104", "aggregate_metrics", 3, "2026-12-01T08:55:00Z", "failed", "Column user_uuid is missing from the source query."),
    triage: {
      action: "retry",
      confidence: "high",
      reasoning: "The source schema exposed user_id, while the setting used user_uuid.",
      evidence_refs: ["schema:web_events", "configuration:web_analytics_user_column"],
      missing_evidence: [],
      investigation_status: "completed",
      investigation_id: "triage-confirmed-1",
      assessment_id: "assessment-triage-confirmed-1",
    },
    activity: [
      { kind: "resolution_plan_assessment", plan_id: "fixture-plan-confirmed", version: 1, assessment_id: "assessment-confirmed-1" },
      { kind: "approval", plan_id: "fixture-plan-confirmed", version: 1, reviewer_name: "Alex Morgan", approved_at: "2026-12-01T09:02:00Z", expires_at: "2026-12-01T09:32:00Z", used_at: "2026-12-01T09:03:00Z" },
      { kind: "verification", status: "task_recovery_observed", verified_at: "2026-12-01T09:12:00Z" },
    ],
    plans: [{
      plan_id: "fixture-plan-confirmed",
      incident_id: "inc-confirmed",
      version: 1,
      status: "resolved",
      executable: true,
      proposed_action: "retry",
      recovery_basis: "verified_repair",
      reasoning: "The setting now matches the source schema, then both failed tasks succeeded.",
      target: target("aggregate_metrics", 3, "scheduled__2026-12-01T08:00:00+00:00"),
      evidence_refs: ["schema:web_events", "configuration:web_analytics_user_column", "airflow:task_state"],
      missing_evidence: [],
      preconditions: {
        preserved_tasks: [{ target: target("extract_raw_events", 1, "scheduled__2026-12-01T08:00:00+00:00"), state: "success" }],
        verification_requirements: ["Verify aggregate_metrics succeeds.", "Verify write_summary succeeds."],
      },
      operations: [
        { operation_id: "repair-user-column", kind: "set_variable", target: target("aggregate_metrics", 3, "scheduled__2026-12-01T08:00:00+00:00"), setting_key: "web_analytics_user_column", setting_exists: true, expected_value: "user_uuid", new_value: "user_id", description: "Use the column name exposed by the current source schema." },
        { operation_id: "rerun-aggregate", kind: "rerun_task", target: target("aggregate_metrics", 3, "scheduled__2026-12-01T08:00:00+00:00"), expected_state: "failed", description: "Rerun the failed aggregation task." },
        { operation_id: "rerun-summary", kind: "rerun_task", target: target("write_summary", 0, "scheduled__2026-12-01T08:00:00+00:00"), expected_state: "upstream_failed", description: "Rerun the downstream summary after aggregation." },
      ],
    }],
    operations: [
      { plan_id: "fixture-plan-confirmed", version: 1, incident_id: "inc-confirmed", operation: { operation_id: "repair-user-column", kind: "set_variable", target: target("aggregate_metrics", 3, "scheduled__2026-12-01T08:00:00+00:00"), setting_key: "web_analytics_user_column", setting_exists: true, expected_value: "user_uuid", new_value: "user_id" }, status: "succeeded", submitted_at: "2026-12-01T09:03:00Z", result: { accepted: true, effective_value: "user_id" } },
      { plan_id: "fixture-plan-confirmed", version: 1, incident_id: "inc-confirmed", operation: { operation_id: "rerun-aggregate", kind: "rerun_task", target: target("aggregate_metrics", 3, "scheduled__2026-12-01T08:00:00+00:00"), expected_state: "failed" }, status: "succeeded", submitted_at: "2026-12-01T09:04:00Z", result: { accepted: true, observed_state: "success", observed_try_number: 4 } },
      { plan_id: "fixture-plan-confirmed", version: 1, incident_id: "inc-confirmed", operation: { operation_id: "rerun-summary", kind: "rerun_task", target: target("write_summary", 0, "scheduled__2026-12-01T08:00:00+00:00"), expected_state: "upstream_failed" }, status: "succeeded", submitted_at: "2026-12-01T09:08:00Z", result: { accepted: true, observed_state: "success", observed_try_number: 1 } },
    ],
    model_calls: [],
    agent_usage: { triage: { model_requests: 2, tool_calls: 1 }, resolve: { model_requests: 3, tool_calls: 2 } },
  },
  {
    incident_id: "inc-escalated",
    status: "escalated",
    reason: "The current task state needs a reviewer.",
    target: target("aggregate_metrics", 2, "scheduled__2026-12-01T07:00:00+00:00"),
    triage: { action: "escalate", confidence: "low", reasoning: "The evidence does not establish a safe recovery." },
    events: events("web-105", "aggregate_metrics", 2, "2026-12-01T07:40:00Z", "failed", "State requires manual inspection."),
    activity: [], plans: [], operations: [], model_calls: [], agent_usage: {},
  },
];

function send(response, status, value, type = "application/json") {
  response.writeHead(status, { "Content-Type": type, "Cache-Control": "no-store" });
  response.end(type === "application/json" ? JSON.stringify(value) : value);
}

function incidentSummary(incident) {
  const latestPlan = [...(incident.plans ?? [])].sort((left, right) => (right.version ?? 0) - (left.version ?? 0))[0];
  const assessmentLink = (incident.activity ?? []).find((item) =>
    item.kind === "resolution_plan_assessment"
    && item.plan_id === latestPlan?.plan_id
    && item.version === latestPlan?.version);
  return {
    incident_id: incident.incident_id,
    status: incident.status,
    reason: incident.reason,
    target: incident.target,
    triage: incident.triage,
    resolution: incident.resolution,
    verification_status: incident.verification_status,
    verification_result: incident.verification_result,
    received_at: incident.events?.[0]?.timestamp,
    updated_at: incident.updated_at ?? incident.events?.at(-1)?.timestamp,
    latest_event: incident.events?.at(-1),
    latest_activity: incident.activity?.at(-1),
    selected_plan: latestPlan ? { ...latestPlan, assessment_id: assessmentLink?.assessment_id } : null,
    agent_usage: incident.agent_usage ?? {},
    phoenix_url: incident.phoenix_url ?? "http://localhost:6006/",
  };
}

const server = createServer(async (request, response) => {
  const path = new URL(request.url, "http://127.0.0.1:8765").pathname;
  if (request.method === "GET" && path === "/dashboard-config") {
    return send(response, 200, { poll_interval_ms: 5000, daily_budget_usd: 3 });
  }
  if (request.method === "GET" && path === "/budget") {
    return send(response, 200, { day: "2026-12-01", limit: 3, committed: 0.18, available: 2.82 });
  }
  if (request.method === "GET" && path === "/incidents") {
    return send(response, 200, incidents.map(incidentSummary));
  }
  const match = path.match(/^\/incidents\/([^/]+)$/);
  if (request.method === "GET" && match) {
    const incident = incidents.find((item) => item.incident_id === decodeURIComponent(match[1]));
    return incident ? send(response, 200, incident) : send(response, 404, { detail: "The record was not found" });
  }
  if (request.method !== "GET") return send(response, 501, { detail: "Fixture server does not perform actions" });
  const file = path === "/" ? "app/static/index.html" : `app/static/${path.slice("/static/".length)}`;
  try {
    const content = await readFile(resolve(root, file));
    const type = extname(file) === ".css" ? "text/css" : extname(file) === ".mjs" || extname(file) === ".js" ? "text/javascript" : "text/html";
    send(response, 200, content, type);
  } catch {
    send(response, 404, "Not found", "text/plain");
  }
});

server.listen(8765, "127.0.0.1", () => process.stdout.write("Dashboard fixture server on http://127.0.0.1:8765\n"));
