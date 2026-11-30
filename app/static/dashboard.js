"use strict";

const byId = (id) => document.getElementById(id);
const state = { selectedId: null, incident: null, loading: false, busy: false, detailKey: 0 };
const reviewerStorageKey = "pipeline.reviewer_name";
const pollStorageKey = "pipeline.poll_interval_ms";
let pollIntervalMs = 2000;
let refreshTimer;
const editableStatuses = new Set(["pending_approval", "saved"]);
const targetFields = [
  ["airflow_instance", "Airflow instance"], ["dag_id", "DAG"], ["run_id", "Run"],
  ["task_id", "Task"], ["map_index", "Map index"], ["observed_try_number", "Observed attempt"],
];

function node(tag, text, className) {
  const element = document.createElement(tag);
  if (text !== undefined) element.textContent = text;
  if (className) element.className = className;
  return element;
}

function display(value) {
  if (value === undefined || value === null) return "Unknown";
  if (typeof value === "object") return JSON.stringify(value, null, 2);
  return String(value);
}

function label(value) {
  return display(value).replaceAll("_", " ");
}

function list(value) {
  return Array.isArray(value) ? value : [];
}

function notice(id, message) {
  const element = byId(id);
  element.textContent = message;
  element.hidden = !message;
}

async function request(path, body) {
  const options = { headers: { Accept: "application/json" }, cache: "no-store" };
  if (body !== undefined) {
    options.method = "POST";
    options.headers["Content-Type"] = "application/json";
    options.body = JSON.stringify(body);
  }
  const response = await fetch(path, options);
  const text = await response.text();
  let data;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    if (!response.ok) throw new Error(text || `HTTP ${response.status}`);
    throw new Error("The server returned an invalid JSON response.");
  }
  if (!response.ok) {
    const message = data?.detail ?? data?.message ?? data?.error ?? text;
    throw new Error(display(message) || `HTTP ${response.status}`);
  }
  return data;
}

function targetComplete(target) {
  if (!target || typeof target !== "object") return false;
  const namesValid = ["airflow_instance", "dag_id", "run_id", "task_id"].every((key) => typeof target[key] === "string" && target[key].length > 0);
  return namesValid && Number.isInteger(target.map_index) && target.map_index >= -1 && Number.isInteger(target.observed_try_number) && target.observed_try_number >= 0;
}

function targetView(target) {
  const details = node("dl", undefined, "target");
  for (const [key, name] of targetFields) {
    const pair = node("div");
    pair.append(node("dt", name), node("dd", display(target?.[key])));
    details.append(pair);
  }
  return details;
}

function fieldsView(fields) {
  const details = node("dl");
  for (const [name, value] of fields) details.append(node("dt", name), node("dd", display(value)));
  return details;
}

function rawRecord(title, data, open = false) {
  const details = node("details", undefined, "record");
  details.open = open;
  details.append(node("summary", title), node("pre", display(data)));
  return details;
}

// Keep focused controls and open evidence records in place during polling.
function updateSection(id, data, build) {
  const element = byId(id);
  const key = JSON.stringify(data ?? null);
  if (element.dataset.renderKey === key || element.contains(document.activeElement)) return;
  const openRecords = new Set(Array.from(element.querySelectorAll("details[open] summary"), (item) => item.textContent));
  const fragment = document.createDocumentFragment();
  build(fragment);
  for (const details of fragment.querySelectorAll("details")) {
    if (openRecords.has(details.firstElementChild.textContent)) details.open = true;
  }
  element.replaceChildren(fragment);
  element.dataset.renderKey = key;
}

function renderIncidentList(incidents) {
  const container = byId("incident-list");
  const scrollTop = container.scrollTop;
  const ids = new Set(incidents.map((incident) => incident.incident_id));
  for (const child of Array.from(container.children)) {
    if (!ids.has(child.dataset.incidentId)) child.remove();
  }
  for (const incident of incidents) {
    let button = Array.from(container.children).find((item) => item.dataset.incidentId === incident.incident_id);
    if (!button) {
      button = node("button", undefined, "incident-button");
      button.type = "button";
      button.dataset.incidentId = incident.incident_id;
      button.append(node("span"), node("span", undefined, "identifier"), node("span", undefined, "muted"));
      button.addEventListener("click", () => selectIncident(incident.incident_id).catch(() => {}));
      container.append(button);
    }
    button.children[0].textContent = incident.target?.dag_id ?? incident.incident_id;
    button.children[1].textContent = `${incident.target?.task_id ?? "Unknown task"} · ${incident.incident_id}`;
    button.children[2].textContent = label(incident.status);
    button.setAttribute("aria-current", String(incident.incident_id === state.selectedId));
  }
  if (!incidents.length) container.append(node("p", "No incidents recorded.", "empty"));
  container.scrollTop = scrollTop;
  byId("incident-count").textContent = String(incidents.length);
}

function operationView(operation, index) {
  const container = node("div", undefined, "operation");
  container.append(node("h4", `${index + 1}. ${label(operation.kind)}`));
  container.append(node("p", operation.description || "No description supplied."));
  container.append(node("p", `Operation ID: ${display(operation.operation_id)}`, "identifier"));
  container.append(targetView(operation.target));
  if (operation.kind === "set_variable") {
    const oldValue = operation.setting_exists === false ? "Absent" : JSON.stringify(operation.expected_value);
    const newValue = JSON.stringify(operation.new_value);
    container.append(fieldsView([["Setting key", operation.setting_key], ["Expected existence", operation.setting_exists], ["Expected old value", oldValue], ["New value", newValue]]));
  } else if (operation.kind === "rerun_task") {
    container.append(fieldsView([["Expected task state", operation.expected_state], ["Planned change", "Clear this exact task for a rerun"]]));
  } else {
    container.append(node("p", "Manual handling is required. This operation cannot execute.", "muted"));
    container.append(rawRecord("Complete operation", operation));
  }
  return container;
}

function supportedPlan(plan) {
  if (plan.executable !== true || !targetComplete(plan.target)) return false;
  if (typeof plan.plan_id !== "string" || !Number.isInteger(plan.version) || plan.version < 1) return false;
  const operations = list(plan.operations);
  if (!operations.length || list(plan.missing_evidence).length) return false;
  return operations.every((operation) => {
    if (!targetComplete(operation.target) || !operation.operation_id) return false;
    if (operation.kind === "rerun_task") return Boolean(operation.expected_state);
    if (operation.kind !== "set_variable") return false;
    const oldValueKnown = operation.setting_exists === false || (operation.setting_exists === true && typeof operation.expected_value === "string");
    return oldValueKnown && typeof operation.setting_key === "string" && typeof operation.new_value === "string";
  });
}

function actionButton(text, handler, className) {
  const button = node("button", text, className);
  button.type = "button";
  button.disabled = state.busy;
  button.addEventListener("click", handler);
  return button;
}

function planView(plan, latestVersion, activity) {
  const article = node("article", undefined, "plan");
  const heading = node("div", undefined, "plan-heading");
  heading.append(node("h4", `Version ${display(plan.version)}`), node("span", label(plan.status), "status"));
  article.append(heading, node("p", display(plan.plan_id), "identifier"), node("p", plan.reasoning || "No reason supplied."));
  article.append(targetView(plan.target));
  article.append(fieldsView([["Proposed action", plan.proposed_action], ["Recovery basis", plan.recovery_basis], ["Evidence references", list(plan.evidence_refs).join(", ") || "None supplied"], ["Missing evidence", list(plan.missing_evidence).join("\n") || "None reported"]]));
  const operations = list(plan.operations);
  article.append(node("h4", `Exact operations (${operations.length})`));
  if (!operations.length) article.append(node("p", "No operations in this plan.", "muted"));
  operations.forEach((operation, index) => article.append(operationView(operation, index)));
  if (plan.triage) article.append(rawRecord("Stored triage assessment", plan.triage));
  if (plan.attempt_history !== undefined) article.append(rawRecord("Stored attempt history", plan.attempt_history));
  const approvals = activity.filter((item) => item.kind === "approval" && item.plan_id === plan.plan_id && item.version === plan.version);
  for (const approval of approvals) {
    article.append(node("h4", "Recorded approval"));
    article.append(fieldsView([["Reviewer name", approval.reviewer_name], ["Plan version", approval.version], ["Approved at", approval.approved_at], ["Expires at", approval.expires_at]]));
  }
  const latest = plan.version === latestVersion;
  const manualReview = plan.status === "needs_review" && plan.executable === false;
  if (latest && (editableStatuses.has(plan.status) || manualReview)) {
    const actions = node("div", undefined, "actions");
    actions.append(actionButton("Save for manual review", () => changePlan(plan, "save")));
    actions.append(actionButton("Reject plan", () => changePlan(plan, "reject"), "reject"));
    if (supportedPlan(plan)) {
      const approve = actionButton("Approve and execute", () => changePlan(plan, "approve"), "primary");
      approve.dataset.approval = "true";
      approve.disabled = state.busy || !byId("reviewer-name").value.trim();
      approve.setAttribute("aria-describedby", "reviewer-help");
      actions.append(approve);
      article.append(node("p", "Approval covers all operations and the exact task set above. Enter Reviewer name under Settings before approval.", "approval-note"));
    } else {
      article.append(node("p", "This plan requires manual review. Execution is unavailable.", "approval-note"));
    }
    for (const button of actions.querySelectorAll("button")) {
      button.dataset.planId = plan.plan_id;
      button.dataset.planVersion = String(plan.version);
    }
    article.append(actions);
  } else if (!latest) {
    article.append(node("p", "A newer stored version exists. This version has no action controls.", "muted"));
  } else {
    article.append(node("p", "This stored plan has no pending review action. Refresh to read its current result.", "muted"));
  }
  return article;
}

function syncPlanControls() {
  const plans = list(state.incident?.plans);
  for (const button of byId("plans").querySelectorAll("button[data-plan-id]")) {
    const plan = plans.find((item) => item.plan_id === button.dataset.planId && String(item.version) === button.dataset.planVersion);
    const newerVersion = plans.some((item) => item.plan_id === button.dataset.planId && item.version > Number(button.dataset.planVersion));
    const editable = plan && (editableStatuses.has(plan.status) || (plan.status === "needs_review" && plan.executable === false)) && !newerVersion;
    button.disabled = state.busy || !editable;
    if (button.dataset.approval && editable) {
      button.disabled = button.disabled || !supportedPlan(plan) || !byId("reviewer-name").value.trim();
    }
  }
}

function renderIncident(incident) {
  state.incident = incident;
  byId("empty-selection").hidden = true;
  byId("selected-incident").hidden = false;
  byId("incident-title").textContent = incident.target?.dag_id ?? "Incident";
  byId("incident-id").textContent = incident.incident_id;
  byId("incident-status").textContent = label(incident.status);
  byId("incident-reason").textContent = incident.reason ?? "No reason supplied.";
  byId("prepare").disabled = state.busy || !targetComplete(incident.target);
  updateSection("incident-target", incident.target, (fragment) => fragment.append(targetView(incident.target)));
  updateSection("triage", incident.triage, (fragment) => {
    fragment.append(node("h3", "Triage assessment"));
    if (incident.triage) fragment.append(rawRecord("Assessment, evidence, and uncertainty", incident.triage, true));
    else fragment.append(node("p", "No triage assessment recorded.", "muted"));
  });
  updateSection("usage", { calls: incident.model_calls, agents: incident.agent_usage, id: incident.incident_id }, (fragment) => {
    fragment.append(node("h3", "Agent usage and local traces"));
    const traceLink = node("a", "Open local Phoenix");
    traceLink.href = "http://localhost:6006/";
    traceLink.target = "_blank";
    traceLink.rel = "noopener noreferrer";
    fragment.append(traceLink, node("p", `Phoenix session ID: ${incident.incident_id}`, "identifier"));
    const calls = list(incident.model_calls);
    if (!calls.length) fragment.append(node("p", "No model requests recorded. Token usage is unknown.", "muted"));
    for (const call of calls) {
      const usage = call.usage ?? {};
      const count = (value) => Number.isInteger(value) && value >= 0 ? value : "Unknown";
      fragment.append(fieldsView([["Agent", call.agent], ["Requested at", call.requested_at ?? "Unknown"], ["Request status", call.status], ["Input tokens", count(usage.prompt_tokens)], ["Output tokens", count(usage.completion_tokens)], ["Total tokens", count(usage.total_tokens)], ["Actual cost", call.actual_cost ?? "Unknown"], ["Reserved maximum cost", call.maximum_cost]]));
    }
    for (const [agent, usage] of Object.entries(incident.agent_usage ?? {})) {
      fragment.append(fieldsView([["Agent", agent], ["Model requests", usage?.model_requests ?? "Unknown"], ["Tool calls", usage?.tool_calls ?? "Unknown"]]));
    }
  });
  const plans = list(incident.plans);
  const activity = list(incident.activity);
  const latestVersions = new Map();
  for (const plan of plans) latestVersions.set(plan.plan_id, Math.max(latestVersions.get(plan.plan_id) ?? 0, plan.version));
  updateSection("plans", { plans, activity, busy: state.busy, incident: incident.incident_id }, (fragment) => {
    if (!plans.length) fragment.append(node("p", "No recovery plan recorded.", "empty"));
    for (const plan of [...plans].sort((left, right) => right.version - left.version)) {
      fragment.append(planView(plan, latestVersions.get(plan.plan_id), activity));
    }
  });
  updateSection("operations", incident.operations, (fragment) => {
    if (!list(incident.operations).length) fragment.append(node("p", "No operations submitted.", "empty"));
    for (const operation of list(incident.operations)) {
      const record = node("div", undefined, "record");
      record.append(node("h4", `${label(operation.operation?.kind)} · ${label(operation.status)}`));
      record.append(fieldsView([["Plan", operation.plan_id], ["Version", operation.version], ["Operation key", operation.operation_key], ["Submitted at", operation.submitted_at]]));
      record.append(targetView(operation.operation?.target));
      record.append(rawRecord("Exact operation and observed result", operation, true));
      fragment.append(record);
    }
  });
  updateSection("history", incident.events, (fragment) => {
    const events = list(incident.events);
    if (!events.length) fragment.append(node("p", "No event history recorded.", "empty"));
    for (const event of events) {
      fragment.append(rawRecord(`Event ${display(event.event_id)} · ${display(event.timestamp)}`, event, true));
    }
  });
  syncPlanControls();
  const evidence = activity.filter((item) => !["approval", "status", "plan", "saved", "operation", "operation_result"].includes(item.kind));
  updateSection("evidence", { events: incident.events, evidence }, (fragment) => {
    if (!evidence.length && !list(incident.events).length) fragment.append(node("p", "No evidence recorded.", "empty"));
    for (const event of list(incident.events)) {
      if (event.metadata) fragment.append(rawRecord(`Event metadata and task states · ${display(event.event_id)}`, event.metadata, true));
    }
    for (const item of evidence) fragment.append(rawRecord(`${label(item.kind)} · ${display(item.evidence_id ?? item.tool ?? item.timestamp)}`, item, true));
  });
  updateSection("activity", activity, (fragment) => {
    if (!activity.length) fragment.append(node("p", "No activity recorded.", "empty"));
    for (const item of [...activity].reverse()) fragment.append(rawRecord(`${label(item.kind)} · ${display(item.approved_at ?? item.timestamp ?? item.status)}`, item, item.kind === "approval"));
  });
}

async function selectIncident(incidentId) {
  state.selectedId = incidentId;
  state.detailKey += 1;
  state.incident = null;
  notice("message", "");
  notice("action-error", "");
  for (const button of byId("incident-list").querySelectorAll("button")) button.setAttribute("aria-current", String(button.dataset.incidentId === incidentId));
  byId("selected-incident").hidden = true;
  byId("empty-selection").hidden = false;
  byId("empty-selection").textContent = "Loading incident...";
  await refreshDetail();
}

async function refreshDetail() {
  const incidentId = state.selectedId;
  const detailKey = state.detailKey;
  if (!incidentId) return;
  try {
    const incident = await request(`/incidents/${encodeURIComponent(incidentId)}`);
    const recordsValid = ["events", "activity", "plans", "operations"].every((key) => Array.isArray(incident?.[key]));
    if (!incident || incident.incident_id !== incidentId || !recordsValid) throw new Error("The server returned an invalid incident record.");
    if (state.selectedId === incidentId && detailKey === state.detailKey) renderIncident(incident);
  } catch (error) {
    if (state.selectedId === incidentId) notice("error", error.message);
    throw error;
  }
}

function renderBudget(budget) {
  const values = [budget?.limit, budget?.committed, budget?.available];
  const valuesKnown = values.every((value) => typeof value === "number" || (typeof value === "string" && value.trim() !== ""));
  const amounts = values.map(Number);
  if (!valuesKnown || !budget?.day || amounts.some((amount) => !Number.isFinite(amount) || amount < 0)) throw new Error("The server returned an invalid budget record.");
  const [limit, committed, available] = amounts.map((amount) => amount.toFixed(2));
  byId("budget").textContent = `UTC ${budget.day} · $${committed} committed · $${available} available of $${limit}`;
}

async function refresh() {
  if (state.loading || state.busy) return;
  state.loading = true;
  const errors = [];
  try {
    const results = await Promise.allSettled([request("/incident-summaries"), request("/budget")]);
    const [incidentsResult, budgetResult] = results;
    if (incidentsResult.status === "fulfilled") {
      const incidents = incidentsResult.value;
      if (!Array.isArray(incidents) || incidents.some((incident) => typeof incident?.incident_id !== "string")) {
        errors.push("The server returned an invalid incident list.");
      } else {
        if (!state.selectedId && incidents.length) state.selectedId = incidents[0].incident_id;
        renderIncidentList(incidents);
        try { await refreshDetail(); } catch (error) { errors.push(error.message); }
        if (!incidents.length && !state.selectedId) byId("empty-selection").textContent = "No incidents recorded.";
      }
    } else errors.push(incidentsResult.reason.message);
    if (budgetResult.status === "fulfilled") {
      try { renderBudget(budgetResult.value); } catch (error) { errors.push(error.message); }
    } else {
      errors.push(budgetResult.reason.message);
      byId("budget").textContent = "UTC model budget unavailable";
    }
    notice("error", errors.join("\n"));
    byId("connection-status").textContent = errors.length ? "Refresh failed. Retry with Refresh now." : "Connected";
    if (!errors.length) byId("last-updated").textContent = `Updated ${new Date().toLocaleTimeString()} · Refresh every ${pollIntervalMs / 1000} seconds`;
  } finally {
    state.loading = false;
  }
}

async function mutate(path, body, message) {
  if (state.busy) return;
  state.busy = true;
  const focusedAction = byId("plans").contains(document.activeElement) ? document.activeElement.textContent : null;
  notice("action-error", "");
  notice("message", "Request in progress...");
  byId("prepare").disabled = true;
  for (const button of byId("plans").querySelectorAll("button")) button.disabled = true;
  try {
    await request(path, body);
    notice("message", message);
  } catch (error) {
    notice("action-error", error.message);
    notice("message", "The request did not complete. Refresh the record before you retry.");
  } finally {
    state.busy = false;
    // Force the next render after a button action, including a server conflict.
    delete byId("plans").dataset.renderKey;
    if (byId("plans").contains(document.activeElement)) document.activeElement.blur();
    await refreshDetail().catch(() => {});
    byId("prepare").disabled = !targetComplete(state.incident?.target);
    if (focusedAction) {
      const button = Array.from(byId("plans").querySelectorAll("button")).find((item) => item.textContent === focusedAction);
      if (button) button.focus({ preventScroll: true });
      else byId("incident-detail").focus({ preventScroll: true });
    }
  }
}

function changePlan(plan, action) {
  const body = { version: plan.version };
  if (action === "approve") {
    const reviewer = byId("reviewer-name").value.trim();
    if (!reviewer) {
      byId("settings").open = true;
      byId("reviewer-name").focus();
      return;
    }
    body.reviewer_name = reviewer;
  }
  const messages = {
    save: "Plan saved for manual review. Execution was not queued.",
    reject: "Plan rejected.",
    approve: "Approval recorded. Execution was queued. Recovery is not yet verified.",
  };
  return mutate(`/plans/${encodeURIComponent(plan.plan_id)}/${action}`, body, messages[action]);
}

byId("prepare").addEventListener("click", () => {
  const incident = state.incident;
  if (!targetComplete(incident?.target)) return;
  const target = incident.target;
  mutate("/resolve", { incident_id: incident.incident_id, dag_id: target.dag_id, task_id: target.task_id, target }, "Recovery plan request completed. Review the stored plan before approval.");
});
byId("refresh").addEventListener("click", () => {
  notice("action-error", "");
  refresh();
});
byId("reviewer-name").addEventListener("input", (event) => {
  const name = event.target.value;
  try {
    localStorage.setItem(reviewerStorageKey, name);
    byId("settings-status").textContent = name.trim() ? "Reviewer name saved in this browser." : "Enter a reviewer name before approval.";
  } catch {
    byId("settings-status").textContent = "This browser cannot save the name. Enter it again for a future session.";
  }
  syncPlanControls();
});
function setPollInterval(value) {
  const seconds = Number(value);
  if (!Number.isInteger(seconds) || seconds < 2 || seconds > 3600) return;
  pollIntervalMs = seconds * 1000;
  localStorage.setItem(pollStorageKey, String(pollIntervalMs));
  clearInterval(refreshTimer);
  refreshTimer = setInterval(refresh, pollIntervalMs);
  byId("last-updated").textContent = `Refresh every ${seconds} seconds`;
}
byId("poll-interval").addEventListener("change", (event) => setPollInterval(event.target.value));
try {
  byId("reviewer-name").value = localStorage.getItem(reviewerStorageKey) ?? "";
} catch {
  byId("settings-status").textContent = "This browser cannot read the saved name.";
}
request("/dashboard-config").then((config) => {
  byId("daily-budget").value = Number(config.daily_budget_usd).toFixed(2);
  const savedInterval = localStorage.getItem(pollStorageKey);
  const interval = savedInterval ? Number(savedInterval) : Number(config.poll_interval_ms);
  pollIntervalMs = Number.isInteger(interval) && interval >= 2000 && interval <= 3600000 ? interval : 2000;
  byId("poll-interval").value = String(pollIntervalMs / 1000);
}).catch(() => {
  byId("poll-interval").value = "2";
  byId("daily-budget").value = "Unavailable";
}).finally(() => {
  refresh();
  refreshTimer = setInterval(refresh, pollIntervalMs);
});
