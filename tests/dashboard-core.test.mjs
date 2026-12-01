import test from "node:test";
import assert from "node:assert/strict";

import { incidentAttemptLabel, incidentPipelineName, incidentProgress, incidentRunLabel, filterIncidents, incidentTab, reviewActions, selectedIncidentId, sortIncidentsNewestFirst } from "../app/static/dashboard-core.mjs";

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
  })), "triaged");
  assert.equal(incidentTab(incident("active", "executing", "2026-12-01T10:00:00Z", {
    selected_plan: { plan_id: "plan-1", version: 1, status: "executing", assessment_id: "assessment-1" },
  })), "approved");
});

test("tab filters keep verified recoveries separate from triage outcomes", () => {
  const incidents = [
    incident("new", "queued", "2026-12-01T10:00:00Z"),
    incident("review", "needs_review", "2026-12-01T09:00:00Z"),
    incident("approved", "executing", "2026-12-01T08:00:00Z"),
    incident("resolved", "resolved", "2026-12-01T07:00:00Z"),
    incident("escalated", "escalated", "2026-12-01T06:00:00Z"),
    incident("skip-result", "assessed", "2026-12-01T05:00:00Z", { triage: { action: "skip" } }),
    incident("stale", "stale", "2026-12-01T04:00:00Z"),
    incident("rejected", "rejected", "2026-12-01T03:00:00Z"),
  ];

  assert.deepEqual(filterIncidents(incidents, "awaiting-triage").map((item) => item.incident_id), ["new", "review"]);
  assert.deepEqual(filterIncidents(incidents, "triaged").map((item) => item.incident_id), ["escalated", "skip-result", "stale", "rejected"]);
  assert.deepEqual(filterIncidents(incidents, "approved").map((item) => item.incident_id), ["approved"]);
  assert.deepEqual(filterIncidents(incidents, "confirmed").map((item) => item.incident_id), ["resolved"]);
});

test("search matches pipeline names and incident IDs", () => {
  const incidents = [
    incident("inc-10", "queued", "2026-12-01T10:00:00Z", { target: { dag_id: "web_analytics", task_id: "write_summary" } }),
    incident("inc-20", "queued", "2026-12-01T09:00:00Z", { target: { dag_id: "orders_daily", task_id: "load_orders" } }),
  ];

  assert.deepEqual(filterIncidents(incidents, "awaiting-triage", "WEB_ANA").map((item) => item.incident_id), ["inc-10"]);
  assert.deepEqual(filterIncidents(incidents, "awaiting-triage", "inc-20").map((item) => item.incident_id), ["inc-20"]);
});

test("new arrivals do not replace a selected incident during polling", () => {
  const incidents = [
    incident("newest", "queued", "2026-12-01T10:12:00Z"),
    incident("selected", "needs_review", "2026-12-01T10:10:00Z"),
  ];

  assert.equal(selectedIncidentId("selected", incidents, "awaiting-triage"), "selected");
  assert.equal(selectedIncidentId(null, incidents, "awaiting-triage"), "newest");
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
  assert.equal(incidentTab(item), "triaged");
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
  assert.equal(filterIncidents([{incident_id: "uuid", status: "assessed", latest_event: {pipeline_id: "pl_crm_sync"}}], "awaiting-triage", "pl_crm_sync").length, 1);
});


test("polling preserves selected identity through every recovery state", () => {
  for (const status of ["pending_approval", "approved", "executing", "verifying", "resolved", "escalated"]) {
    const items = [incident("newest", "queued", "2026-12-01T10:15:00Z"), incident("chosen", status, "2026-12-01T10:00:00Z")];
    assert.equal(selectedIncidentId("chosen", items, "awaiting-triage"), "chosen", status);
  }
  assert.equal(selectedIncidentId("removed", [incident("newest", "queued", "2026-12-01T10:15:00Z")], "awaiting-triage"), "newest");
});

test("four tabs keep unfinished, triaged, approved, and verified records visible", () => {
  const items = [
    { incident_id: "retry", status: "native_retry" },
    { incident_id: "queued", status: "queued" },
    { incident_id: "stopped", status: "needs_review", triage: { investigation_status: "stopped" } },
    { incident_id: "attention", status: "needs_review" },
    { incident_id: "triaged", status: "assessed", triage: { action: "retry", investigation_status: "completed" } },
    { incident_id: "skip", status: "assessed", triage: { action: "skip", investigation_status: "completed" } },
    { incident_id: "escalate", status: "escalated" },
    { incident_id: "manual", status: "manual" },
    { incident_id: "review", status: "pending_approval", selected_plan: { status: "pending_approval" } },
    { incident_id: "executing", status: "executing" },
    { incident_id: "verified", status: "resolved" },
  ];

  assert.deepEqual(filterIncidents(items, "awaiting-triage").map((item) => item.incident_id), ["retry", "queued", "stopped", "attention"]);
  assert.deepEqual(filterIncidents(items, "triaged").map((item) => item.incident_id), ["triaged", "skip", "escalate", "manual", "review"]);
  assert.deepEqual(filterIncidents(items, "approved").map((item) => item.incident_id), ["executing"]);
  assert.deepEqual(filterIncidents(items, "confirmed").map((item) => item.incident_id), ["verified"]);
});

test("card status and progress labels distinguish waiting, stopped, manual, and review states", () => {
  assert.deepEqual(incidentProgress({ status: "native_retry" }), {
    status: "Waiting for native retry", triage: "Not started", resolution: "Not started",
  });
  assert.deepEqual(incidentProgress({ status: "queued" }), {
    status: "Queued", triage: "Not started", resolution: "Not started",
  });
  assert.deepEqual(incidentProgress({ status: "investigating" }), {
    status: "Investigating", triage: "Processing", resolution: "Not started",
  });
  assert.deepEqual(incidentProgress({ status: "needs_review", triage: { investigation_status: "stopped" } }), {
    status: "Stopped", triage: "Stopped", resolution: "Not started",
  });
  assert.deepEqual(incidentProgress({ status: "needs_review" }), {
    status: "Needs attention", triage: "Not started", resolution: "Not started",
  });
  assert.deepEqual(incidentProgress({ status: "pending_approval", selected_plan: { status: "pending_approval" } }), {
    status: "Ready for review", triage: "Not required", resolution: "Ready for review",
  });
  assert.deepEqual(incidentProgress({ status: "manual" }), {
    status: "Manual handling", triage: "Not required", resolution: "Not required",
  });
});

test("triage decisions and verified resolutions show their real progress", () => {
  assert.deepEqual(incidentProgress({ status: "assessed", triage: { action: "retry", investigation_status: "completed" } }), {
    status: "Triaged", triage: "Ready for review", resolution: "Not started",
  });
  assert.deepEqual(incidentProgress({ status: "assessed", triage: { action: "skip", investigation_status: "completed" } }), {
    status: "Skipped", triage: "Ready for review", resolution: "Not required",
  });
  assert.deepEqual(incidentProgress({ status: "needs_review", triage: { action: "escalate", investigation_status: "completed" } }), {
    status: "Needs attention", triage: "Ready for review", resolution: "Not required",
  });
  assert.deepEqual(incidentProgress({ status: "needs_review", resolution: { investigation_status: "stopped" } }), {
    status: "Stopped", triage: "Not required", resolution: "Stopped",
  });
  assert.deepEqual(incidentProgress({ status: "resolving", triage: { action: "retry", investigation_status: "completed" }, resolution: { investigation_status: "active" } }), {
    status: "Investigating", triage: "Ready for review", resolution: "Processing",
  });
  assert.deepEqual(incidentProgress({ status: "resolved", triage: { action: "retry", investigation_status: "completed" }, resolution: { investigation_status: "completed" } }), {
    status: "Resolved", triage: "Ready for review", resolution: "Complete",
  });
});

test("run labels distinguish multiple runs and never invent a missing target", () => {
  const first = { target: { run_id: "scheduled__2026-12-01T08:00:00+00:00", observed_try_number: 2 } };
  const second = { latest_event: { target: { run_id: "scheduled__2026-12-01T10:00:00+00:00", observed_try_number: 3 } } };
  assert.equal(incidentRunLabel(first), "Dec 1, 08:00 UTC");
  assert.equal(incidentRunLabel(second), "Dec 1, 10:00 UTC");
  assert.equal(incidentAttemptLabel(first), "Attempt 2");
  assert.equal(incidentAttemptLabel(second), "Attempt 3");
  assert.equal(incidentRunLabel({ latest_event: { pipeline_id: "pl_crm_sync" } }), "No run supplied");
  assert.equal(incidentAttemptLabel({ latest_event: { pipeline_id: "pl_crm_sync" } }), "Attempt not supplied");
  assert.deepEqual(filterIncidents([
    { incident_id: "first-run", status: "queued", latest_event: { pipeline_id: "pl_crm_sync", target: { run_id: "scheduled__2026-12-01T08:00:00+00:00" } } },
    { incident_id: "second-run", status: "queued", latest_event: { pipeline_id: "pl_crm_sync", target: { run_id: "scheduled__2026-12-01T10:00:00+00:00" } } },
  ], "awaiting-triage", "10:00").map((item) => item.incident_id), ["second-run"]);
});

test("each tab sorts its own records newest first", () => {
  const items = [
    { incident_id: "old-triaged", status: "assessed", latest_event: { timestamp: "2026-12-01T08:00:00Z" }, triage: { action: "retry", investigation_status: "completed" } },
    { incident_id: "new-awaiting", status: "queued", latest_event: { timestamp: "2026-12-01T10:00:00Z" } },
    { incident_id: "new-triaged", status: "assessed", latest_event: { timestamp: "2026-12-01T09:00:00Z" }, triage: { action: "retry", investigation_status: "completed" } },
    { incident_id: "old-awaiting", status: "queued", latest_event: { timestamp: "2026-12-01T07:00:00Z" } },
  ];
  assert.deepEqual(filterIncidents(items, "awaiting-triage").map((item) => item.incident_id), ["new-awaiting", "old-awaiting"]);
  assert.deepEqual(filterIncidents(items, "triaged").map((item) => item.incident_id), ["new-triaged", "old-triaged"]);
});
