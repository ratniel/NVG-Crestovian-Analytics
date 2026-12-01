import test from "node:test";
import assert from "node:assert/strict";

import { incidentPipelineName, filterIncidents, incidentTab, reviewActions, selectedIncidentId, sortIncidentsNewestFirst } from "../app/static/dashboard-core.mjs";

const incident = (incident_id, status, timestamp, overrides = {}) => ({
  incident_id,
  status,
  events: [{ timestamp }],
  ...overrides,
});

test("incidents sort newest first and preserve input order for timestamp ties", () => {
  const incidents = [
    incident("older", "queued", "2026-12-01T10:00:00Z"),
    incident("tie-first", "queued", "2026-12-01T10:10:00Z"),
    incident("newest", "queued", "2026-12-01T10:11:00Z"),
    incident("tie-second", "queued", "2026-12-01T10:10:00Z"),
  ];

  assert.deepEqual(
    sortIncidentsNewestFirst(incidents).map((item) => item.incident_id),
    ["newest", "tie-first", "tie-second", "older"],
  );
});

test("summary incidents sort by latest event time and preserve stable selection", () => {
  const incidents = [
    { incident_id: "later-update", updated_at: "2026-12-01T10:13:00Z", latest_event: { timestamp: "2026-12-01T10:00:00Z" }, status: "needs_review" },
    { incident_id: "new-event", updated_at: "2026-12-01T10:12:00Z", latest_event: { timestamp: "2026-12-01T10:12:00Z" }, status: "needs_review" },
    { incident_id: "same-time", updated_at: "2026-12-01T10:11:00Z", latest_event: { timestamp: "2026-12-01T10:12:00Z" }, status: "needs_review" },
  ];

  assert.deepEqual(sortIncidentsNewestFirst(incidents).map((item) => item.incident_id), ["new-event", "same-time", "later-update"]);
  assert.equal(selectedIncidentId("later-update", incidents, "unapproved"), "later-update");
});

test("summary selected plan controls the incident tab", () => {
  assert.equal(incidentTab(incident("pending", "assessed", "2026-12-01T10:00:00Z", {
    selected_plan: { plan_id: "plan-1", version: 1, status: "pending_approval", assessment_id: "assessment-1" },
  })), "unapproved");
  assert.equal(incidentTab(incident("active", "executing", "2026-12-01T10:00:00Z", {
    selected_plan: { plan_id: "plan-1", version: 1, status: "executing", assessment_id: "assessment-1" },
  })), "approved");
});

test("tab filters keep recovery outcomes out of confirmed resolutions", () => {
  const incidents = [
    incident("new", "queued", "2026-12-01T10:00:00Z"),
    incident("review", "needs_review", "2026-12-01T09:00:00Z"),
    incident("approved", "executing", "2026-12-01T08:00:00Z"),
    incident("resolved", "resolved", "2026-12-01T07:00:00Z"),
    incident("escalated", "escalated", "2026-12-01T06:00:00Z"),
    incident("skip-result", "assessed", "2026-12-01T05:00:00Z", { triage: { action: "skip" } }),
  ];

  assert.deepEqual(filterIncidents(incidents, "unapproved").map((item) => item.incident_id), ["new", "review"]);
  assert.deepEqual(filterIncidents(incidents, "approved").map((item) => item.incident_id), ["approved"]);
  assert.deepEqual(filterIncidents(incidents, "confirmed").map((item) => item.incident_id), ["resolved"]);
  assert.deepEqual(filterIncidents(incidents, "outcomes").map((item) => item.incident_id), ["escalated", "skip-result"]);
});

test("search matches pipeline names and incident IDs", () => {
  const incidents = [
    incident("inc-10", "queued", "2026-12-01T10:00:00Z", { target: { dag_id: "web_analytics", task_id: "write_summary" } }),
    incident("inc-20", "queued", "2026-12-01T09:00:00Z", { target: { dag_id: "orders_daily", task_id: "load_orders" } }),
  ];

  assert.deepEqual(filterIncidents(incidents, "unapproved", "WEB_ANA").map((item) => item.incident_id), ["inc-10"]);
  assert.deepEqual(filterIncidents(incidents, "unapproved", "inc-20").map((item) => item.incident_id), ["inc-20"]);
});

test("new arrivals do not replace a selected incident during polling", () => {
  const incidents = [
    incident("newest", "queued", "2026-12-01T10:12:00Z"),
    incident("selected", "needs_review", "2026-12-01T10:10:00Z"),
  ];

  assert.equal(selectedIncidentId("selected", incidents, "unapproved"), "selected");
  assert.equal(selectedIncidentId(null, incidents, "unapproved"), "newest");
});

test("polling preserves selection when its incident leaves the active tab", () => {
  const incidents = [
    incident("new-review", "needs_review", "2026-12-01T10:12:00Z"),
    incident("selected-resolved", "resolved", "2026-12-01T10:10:00Z"),
  ];

  assert.equal(selectedIncidentId("selected-resolved", incidents, "unapproved"), "selected-resolved");
});

test("plan controls require the latest valid executable plan and a reviewer", () => {
  const target = { airflow_instance: "a", dag_id: "d", run_id: "r", task_id: "t", map_index: -1, observed_try_number: 1 };
  const plan = {
    plan_id: "plan-1",
    version: 2,
    status: "pending_approval",
    executable: true,
    target,
    operations: [{ operation_id: "rerun-1", kind: "rerun_task", target, expected_state: "failed" }],
    missing_evidence: [],
  };

  assert.deepEqual(reviewActions(plan, true, ""), { save: true, reject: true, canExecute: true, approve: false, resolveAgain: true });
  assert.equal(reviewActions(plan, true, "Reviewer").approve, true);
  assert.equal(reviewActions(plan, false, "Reviewer").approve, false);
  assert.equal(reviewActions({ ...plan, executable: false }, true, "Reviewer").approve, false);
});


test("a resolution plan takes precedence over an earlier triage escalation", () => {
  const item = {status: "pending_approval", triage: {action: "escalate"}, selected_plan: {status: "pending_approval"}};
  assert.equal(incidentTab(item), "unapproved");
  assert.equal(incidentTab({...item, status: "executing", selected_plan: {status: "executing"}}), "approved");
});


test("an explicitly selected history incident survives polling in a main tab", () => {
  const items = [incident("new", "queued", "2026-12-01T10:12:00Z"), incident("history", "escalated", "2026-12-01T10:00:00Z")];
  assert.equal(selectedIncidentId("history", items, "unapproved"), "history");
});


test("summary and detail use the same pipeline name for sample events", () => {
  assert.equal(incidentPipelineName({incident_id: "uuid", latest_event: {pipeline_id: "pl_crm_sync"}}), "pl_crm_sync");
  assert.equal(incidentPipelineName({incident_id: "uuid", events: [{pipeline_id: "pl_crm_sync"}]}), "pl_crm_sync");
  assert.equal(incidentPipelineName({target: {dag_id: "web_analytics"}}), "web_analytics");
  assert.equal(filterIncidents([{incident_id: "uuid", status: "assessed", latest_event: {pipeline_id: "pl_crm_sync"}}], "unapproved", "pl_crm_sync").length, 1);
});


test("polling preserves selected identity through every recovery state", () => {
  for (const status of ["pending_approval", "approved", "executing", "verifying", "resolved", "escalated"]) {
    const items = [incident("newest", "queued", "2026-12-01T10:15:00Z"), incident("chosen", status, "2026-12-01T10:00:00Z")];
    assert.equal(selectedIncidentId("chosen", items, "unapproved"), "chosen", status);
  }
  assert.equal(selectedIncidentId("removed", [incident("newest", "queued", "2026-12-01T10:15:00Z")], "unapproved"), "newest");
});
