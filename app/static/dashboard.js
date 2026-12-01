import { filterIncidents, incidentTab, reviewActions, selectedIncidentId } from "./dashboard-core.mjs";

const byId = (id) => document.getElementById(id);
const state = { selectedId: null, incident: null, incidents: [], tab: "unapproved", loading: false, busy: false, progressStatus: null, detailKey: 0 };
const reviewerStorageKey = "pipeline.reviewer_name";
const pollStorageKey = "pipeline.poll_interval_ms";
const tabs = ["unapproved", "approved", "confirmed"];
const editableStatuses = new Set(["pending_approval", "saved", "needs_review"]);
const targetFields = [
  ["airflow_instance", "Airflow instance"], ["dag_id", "DAG"], ["run_id", "Run"],
  ["task_id", "Task"], ["map_index", "Map index"], ["observed_try_number", "Observed attempt"],
];
let pollIntervalMs = 2000;
let refreshTimer;

function node(tag, text, className) {
  const element = document.createElement(tag);
  if (text !== undefined) element.textContent = text;
  if (className) element.className = className;
  return element;
}

function display(value) {
  if (value === undefined || value === null || value === "") return "Unknown";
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
  const details = node("dl", undefined, "assessment-grid");
  for (const [name, value] of fields) details.append(node("dt", name), node("dd", display(value)));
  return details;
}

function disclosure(title, data, open = false) {
  const details = node("details", undefined, "record");
  details.open = open;
  details.append(node("summary", title), node("pre", display(data)));
  return details;
}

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

function eventTimestamp(incident) {
  if (incident.latest_event && typeof incident.latest_event === "object") return incident.latest_event;
  const events = list(incident.events);
  return events
    .map((event, index) => ({ event, index, timestamp: Date.parse(event.timestamp) }))
    .filter((item) => Number.isFinite(item.timestamp))
    .sort((left, right) => right.timestamp - left.timestamp || left.index - right.index)[0]?.event ?? {};
}

function statusClass(value) {
  return `status status-${String(value ?? "unknown").replaceAll(/[^a-z0-9_-]/gi, "-")}`;
}

function rowTime(incident) {
  const timestamp = eventTimestamp(incident).timestamp ?? incident.received_at ?? incident.updated_at;
  if (!timestamp) return "Time unknown";
  const date = new Date(timestamp);
  return Number.isNaN(date.getTime())
    ? "Time unknown"
    : `${new Intl.DateTimeFormat([], { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", timeZone: "UTC" }).format(date)} UTC`;
}

function rowError(incident) {
  const event = eventTimestamp(incident);
  return event.error_message ?? event.reason ?? incident.reason ?? label(incident.status);
}

function renderIncidentList(incidents) {
  const container = byId("incident-list");
  const scrollTop = container.scrollTop;
  container.replaceChildren();
  for (const incident of incidents) {
    const button = node("button", undefined, "incident-button");
    button.type = "button";
    button.dataset.incidentId = incident.incident_id;
    button.setAttribute("aria-current", String(incident.incident_id === state.selectedId));
    const target = incident.target ?? {};
    const changed = ["status", "plan", "approval", "operation_result"].includes(incident.latest_activity?.kind)
      || list(incident.activity).some((item) => ["status", "plan", "approval", "operation_result"].includes(item.kind));
    const severity = eventTimestamp(incident).severity ?? eventTimestamp(incident).metadata?.severity;
    const status = incident.status === "queued" || !changed ? "NEW" : `UPDATED${severity ? ` · ${label(severity).toUpperCase()}` : ""}`;
    const meta = node("span", undefined, "incident-meta");
    meta.append(node("span", rowTime(incident)), node("span", status, `badge ${statusClass(incident.status)}`));
    button.append(node("span", `${target.dag_id ?? incident.incident_id} · ${target.task_id ?? "Pipeline event"}`, "incident-name"), meta, node("span", rowError(incident), "incident-error"));
    button.addEventListener("click", () => selectIncident(incident.incident_id).catch(() => {}));
    container.append(button);
  }
  if (!incidents.length) container.append(node("p", "No incidents in this view.", "empty"));
  container.scrollTop = scrollTop;
  byId("incident-count").textContent = String(incidents.length);
}

function renderOutcomeList(incidents) {
  const container = byId("outcomes-list");
  container.replaceChildren();
  for (const incident of incidents) {
    const target = incident.target ?? {};
    const button = node("button", undefined, "incident-button");
    button.type = "button";
    button.dataset.incidentId = incident.incident_id;
    button.setAttribute("aria-current", String(incident.incident_id === state.selectedId));
    button.append(node("span", `${target.dag_id ?? incident.incident_id} · ${target.task_id ?? "Pipeline event"}`, "incident-name"), node("span", `${label(incident.status)} · ${rowTime(incident)}`, "incident-meta"));
    button.addEventListener("click", () => selectIncident(incident.incident_id).catch(() => {}));
    container.append(button);
  }
  if (!incidents.length) container.append(node("p", "No skipped, manual, or escalated outcomes.", "empty"));
  byId("count-outcomes").textContent = String(incidents.length);
}

function currentSearch() {
  return byId("incident-search").value;
}

function renderLists() {
  const query = currentSearch();
  const unapproved = filterIncidents(state.incidents, "unapproved", state.tab === "unapproved" ? query : "");
  const approved = filterIncidents(state.incidents, "approved", state.tab === "approved" ? query : "");
  const confirmed = filterIncidents(state.incidents, "confirmed", state.tab === "confirmed" ? query : "");
  const outcomes = filterIncidents(state.incidents, "outcomes");
  const counts = {
    unapproved: filterIncidents(state.incidents, "unapproved").length,
    approved: filterIncidents(state.incidents, "approved").length,
    confirmed: filterIncidents(state.incidents, "confirmed").length,
  };
  for (const tab of tabs) byId(`count-${tab}`).textContent = String(counts[tab]);
  const visible = state.tab === "approved" ? approved : state.tab === "confirmed" ? confirmed : unapproved;
  const tabLabel = state.tab === "confirmed" ? "Confirmed resolutions" : label(state.tab);
  byId("incidents-heading").textContent = tabLabel;
  byId("incident-list").setAttribute("aria-label", `${tabLabel} incidents`);
  renderIncidentList(visible);
  renderOutcomeList(outcomes);
}

function renderAssessment(section, title, assessment, maxSentences, options = {}) {
  const heading = node("div", undefined, "assessment-heading");
  heading.append(node("h3", title));
  const status = assessment?.investigation_status ?? assessment?.status;
  if (status === "stopped") {
    heading.append(node("span", "Investigation stopped", "badge status status-failed"));
  } else if (["active", "running", "investigating", "queued"].includes(status)) {
    heading.append(node("span", "Investigating…", "badge status status-investigating"));
  } else if (assessment && status !== "pending") {
    heading.append(node("span", "Complete", "badge status status-success"));
  }
  section.append(heading);
  if (!assessment) {
    section.append(node("p", options.empty ?? "No assessment recorded.", "muted"));
    return;
  }
  const reasoning = assessment.reasoning ?? assessment.reason ?? assessment.summary;
  const fields = [];
  if (assessment.action) fields.push(["Decision", label(assessment.action)]);
  if (assessment.proposed_action) fields.push(["Proposed action", label(assessment.proposed_action)]);
  if (assessment.confidence) fields.push(["Confidence", label(assessment.confidence)]);
  if (reasoning) fields.push([maxSentences === 3 ? "Reason" : "Assessment", reasoning]);
  if (assessment.answer) fields.push(["Answer", assessment.answer]);
  if (assessment.investigation_question) fields.push(["Question", assessment.investigation_question]);
  if (assessment.stop_reason) fields.push(["Stopped reason", assessment.stop_reason]);
  if (assessment.cause) fields.push(["Cause", assessment.cause]);
  if (assessment.missing_evidence?.length) fields.push(["Missing evidence", assessment.missing_evidence.join("\n")]);
  if (assessment.blockers?.length) fields.push(["Blockers", assessment.blockers.join("\n")]);
  section.append(fieldsView(fields));
  const references = list(assessment.evidence ?? assessment.evidence_refs ?? assessment.evidence_items);
  const evidenceRefs = list(assessment.evidence_refs);
  if (references.length || evidenceRefs.length) {
    const evidence = references.length ? references : evidenceRefs;
    section.append(disclosure(`Evidence and provenance · ${evidence.length} references`, evidence));
  }
  if (assessment.investigation_status === "stopped" && assessment.stop_reason) {
    section.append(node("p", assessment.stop_reason, "approval-note"));
  }
}

function planTarget(operation) {
  const target = operation.target ?? {};
  return `${target.dag_id ?? "Unknown DAG"} / ${target.run_id ?? "Unknown run"} / ${target.task_id ?? "Unknown task"} / attempt ${display(target.observed_try_number)}`;
}

function operationView(operation, index) {
  const container = node("div", undefined, "operation");
  container.append(node("span", String(index + 1), "operation-index"));
  const summary = operation.kind === "set_variable"
    ? `Set ${display(operation.setting_key)}`
    : operation.kind === "rerun_task" ? `Rerun ${operation.target?.task_id ?? "task"}` : "Manual action";
  container.append(node("strong", summary));
  const target = node("span", planTarget(operation), "operation-target");
  container.append(target);
  if (operation.kind === "set_variable") {
    const values = node("span", `${operation.setting_exists === false ? "Absent" : display(operation.expected_value)} → ${display(operation.new_value)}`, "operation-target");
    values.title = "Expected old value and proposed new value";
    container.append(values);
  } else if (operation.kind === "rerun_task") {
    container.append(node("span", `Expected state: ${display(operation.expected_state)}`, "operation-target"));
  }
  return container;
}

function actionButton(text, handler, className) {
  const button = node("button", text, className);
  button.type = "button";
  button.disabled = state.busy;
  button.addEventListener("click", handler);
  return button;
}

function latestPlan(plans) {
  return [...list(plans)].sort((left, right) => (right.version ?? 0) - (left.version ?? 0))[0] ?? null;
}

function planActions(plan) {
  const latest = latestPlan(state.incident?.plans);
  const latestVersion = latest?.plan_id === plan.plan_id && latest.version === plan.version;
  const available = reviewActions(plan, latestVersion, byId("reviewer-name").value);
  if (!available.save && !available.reject) return null;
  const actions = node("div", undefined, "actions");
  if (available.save) actions.append(actionButton("Save for manual review", () => changePlan(plan, "save")));
  if (available.reject) actions.append(actionButton("Reject plan", () => changePlan(plan, "reject"), "reject"));
  if (available.canExecute) {
    const approve = actionButton("Approve and execute", () => changePlan(plan, "approve"), "primary");
    approve.disabled = state.busy || !available.approve;
    approve.setAttribute("aria-describedby", "reviewer-help");
    actions.append(approve);
  }
  if (available.resolveAgain) {
    actions.append(actionButton("Resolve again", () => openResolveAgain(plan)));
  }
  for (const button of actions.querySelectorAll("button")) {
    button.dataset.planId = plan.plan_id;
    button.dataset.planVersion = String(plan.version);
    button.dataset.action = button.textContent === "Save for manual review" ? "save"
      : button.textContent === "Reject plan" ? "reject"
        : button.textContent === "Approve and execute" ? "approve" : "resolveAgain";
  }
  return actions;
}

function renderPlan(plan, activity) {
  const article = node("article", undefined, "plan");
  const heading = node("div", undefined, "plan-heading");
  heading.append(node("h4", `Plan version ${display(plan.version)}`), node("span", label(plan.status), statusClass(plan.status)));
  article.append(heading);
  if (plan.reasoning) article.append(node("p", plan.reasoning, "plan-summary"));
  article.append(node("p", `Incident ${display(plan.incident_id)} · Plan ${display(plan.plan_id)}`, "identifier"));
  article.append(targetView(plan.target));
  article.append(fieldsView([["Proposed action", label(plan.proposed_action)], ["Recovery basis", label(plan.recovery_basis)], ["Missing requirements", list(plan.missing_evidence).join("\n") || "None recorded"], ["Verification", plan.verification_requirements?.join("\n") ?? "See recovery checks"]]));
  const operations = list(plan.operations);
  const operationList = node("div", undefined, "operation-list");
  if (!operations.length) operationList.append(node("p", "No operations are stored in this plan.", "empty"));
  operations.forEach((operation, index) => operationList.append(operationView(operation, index)));
  article.append(node("h4", `Exact operations · ${operations.length}`), operationList);
  const preserved = list(plan.preconditions?.preserved_tasks ?? plan.preserved_tasks);
  if (preserved.length) {
    article.append(node("p", `Successful tasks preserved: ${preserved.map((task) => `${task.target?.task_id ?? "task"} (${label(task.state)})`).join(", ")}.`, "preserved"));
  }
  if (plan.preconditions?.verification_requirements) article.append(node("p", `Verification requirements: ${plan.preconditions.verification_requirements.join("; ")}`, "verification"));
  article.append(disclosure("Plan evidence and requirements", { evidence_refs: plan.evidence_refs, missing_evidence: plan.missing_evidence, preconditions: plan.preconditions }));
  const approval = plan.approval ?? activity.find((item) => item.kind === "approval" && item.plan_id === plan.plan_id && item.version === plan.version);
  if (approval) {
    const expired = !approval.used_at && Date.parse(approval.expires_at) <= Date.now();
    const approvalStatus = approval.used_at ? "Used" : expired ? "Expired" : "Unused";
    article.append(fieldsView([
      ["Reviewer", approval.reviewer_name],
      ["Approved at", approval.approved_at],
      ["Approval expires", approval.expires_at],
      ["Approval status", approvalStatus],
      ["Approval used at", approval.used_at ?? "Not used"],
    ]));
  }
  const actions = planActions(plan);
  if (actions) {
    article.append(actions);
    const eligible = reviewActions(plan, true, byId("reviewer-name").value).canExecute;
    article.append(node("p", eligible ? "Approval covers this exact plan version and its operations." : "This plan requires manual review. Execution is unavailable.", "approval-note"));
  }
  return article;
}

function renderUsage(incident) {
  updateSection("usage", { calls: incident.model_calls, agents: incident.agent_usage, id: incident.incident_id, phoenix: incident.phoenix_url }, (fragment) => {
    const calls = list(incident.model_calls);
    const usageRows = [];
    let toolCalls = 0;
    let toolsKnown = true;
    for (const agent of ["triage", "resolve"]) {
      const usage = incident.agent_usage?.[agent];
      if (usage) {
        const investigations = usage.investigation_count ?? "Unknown";
        const requests = usage.model_requests == null ? "Unknown" : `${usage.model_requests} / ${usage.model_request_limit ?? "Unknown"}`;
        const reads = usage.tool_calls == null ? "Unknown" : `${usage.tool_calls} / ${usage.tool_call_limit ?? "Unknown"}`;
        usageRows.push([`${label(agent)} requests across ${investigations} investigations`, requests], [`${label(agent)} evidence reads across ${investigations} investigations`, reads]);
        if (Number.isInteger(usage.tool_calls)) toolCalls += usage.tool_calls;
        else toolsKnown = false;
      }
    }
    const requestValues = ["triage", "resolve"].map((agent) => incident.agent_usage?.[agent]?.model_requests).filter(Number.isInteger);
    const requestCount = calls.length || (requestValues.length ? requestValues.reduce((total, value) => total + value, 0) : "Unknown");
    const tokenValues = calls.map((call) => call.usage?.total_tokens);
    const tokens = tokenValues.length > 0 && tokenValues.every((value) => Number.isInteger(value) && value >= 0)
      ? tokenValues.reduce((total, value) => total + value, 0)
      : "Unknown";
    const actualValues = calls.map((call) => Number(call.actual_cost));
    const actualKnown = calls.length > 0 && calls.every((call, index) => call.actual_cost !== null && call.actual_cost !== undefined && Number.isFinite(actualValues[index]));
    const reservedValues = calls.map((call) => Number(call.maximum_cost));
    const reservedKnown = calls.length > 0 && calls.every((call, index) => call.maximum_cost !== null && call.maximum_cost !== undefined && Number.isFinite(reservedValues[index]));
    const actualCost = actualKnown ? `$${actualValues.reduce((total, value) => total + value, 0).toFixed(4)}` : "Unknown";
    const reservedCost = reservedKnown ? `$${reservedValues.reduce((total, value) => total + value, 0).toFixed(4)}` : "Unknown";
    fragment.append(fieldsView([["Model requests", requestCount], ["Tool calls", toolsKnown ? toolCalls : "Unknown"], ["Total tokens", tokens], ["Actual cost", actualCost], ["Reserved cost", reservedCost], ...usageRows]));
    byId("usage-summary").textContent = `${requestCount} model requests · ${toolsKnown ? toolCalls : "unknown"} tool calls · ${tokens} tokens`;
    const traces = incident.traces ?? {};
    const phoenix = node("a", "Open Phoenix activity");
    phoenix.href = incident.phoenix_url ?? "http://localhost:6006/";
    phoenix.target = "_blank";
    phoenix.rel = "noopener noreferrer";
    fragment.append(phoenix, node("p", `Incident session: ${incident.incident_id}`, "identifier"));
    const callList = node("div");
    if (!calls.length) callList.append(node("p", "No model requests recorded. Token usage and cost are unknown.", "muted"));
    for (const call of calls) {
      const tokenUsage = call.usage ?? {};
      const count = (value) => Number.isInteger(value) && value >= 0 ? value : "Unknown";
      callList.append(disclosure(`${label(call.agent)} · ${display(call.status)} · ${display(call.call_id ?? call.requested_at)}`, {
        investigation_id: call.investigation_id,
        call_id: call.call_id,
        requested_at: call.requested_at,
        input_tokens: count(tokenUsage.prompt_tokens),
        output_tokens: count(tokenUsage.completion_tokens),
        total_tokens: count(tokenUsage.total_tokens),
        actual_cost: call.actual_cost ?? "Unknown",
        reserved_cost: call.maximum_cost ?? "Unknown",
        trace_id: call.trace_id ?? traces[call.investigation_id] ?? "Unknown",
      }));
    }
    fragment.append(callList);
  });
}

function renderIncident(incident) {
  state.incident = incident;
  byId("empty-selection").hidden = true;
  byId("selected-incident").hidden = false;
  const target = incident.target ?? {};
  const latestEvent = eventTimestamp(incident);
  byId("incident-title").textContent = target.dag_id ?? latestEvent.pipeline_id ?? incident.pipeline_id ?? "Pipeline event";
  byId("incident-task").textContent = target.task_id ? `${target.task_id} · ${label(incident.status)}` : label(incident.status);
  byId("incident-id").textContent = incident.incident_id;
  byId("incident-status").textContent = label(incident.status);
  byId("incident-status").className = statusClass(incident.status);
  byId("incident-run").textContent = target.run_id ? `Run ${target.run_id}` : "Run unknown";
  byId("incident-attempt").textContent = `Attempt ${display(target.observed_try_number)}`;
  byId("incident-observed").textContent = `Observed ${display(latestEvent.timestamp)}`;
  byId("incident-reason").textContent = latestEvent.error_message ?? incident.reason ?? "No failure summary was recorded.";
  updateSection("incident-target", { target, snapshot: latestEvent.metadata?.snapshot, retries: latestEvent.retry_count }, (fragment) => {
    fragment.append(targetView(target));
    const snapshot = latestEvent.metadata?.snapshot ?? incident.snapshot;
    if (snapshot) fragment.append(fieldsView([["Live task state", snapshot.state], ["Native retry pending", display(snapshot.native_retry_pending)], ["Retries remaining", display(snapshot.retries_remaining)], ["State observed", snapshot.observed_at ?? "Unknown"]]));
    fragment.append(fieldsView([["Original event status", latestEvent.status], ["Original event time", latestEvent.timestamp], ["Reported retry count", latestEvent.retry_count ?? "Unknown"], ["Pipeline", incident.pipeline_id ?? latestEvent.pipeline_id ?? "Unknown"]]));
  });
  updateSection("triage", incident.triage, (fragment) => renderAssessment(fragment, "Triage", incident.triage, 3, { empty: "Triage has not produced a stored assessment." }));
  const plan = latestPlan(incident.plans);
  const resolution = incident.resolution ?? plan?.assessment ?? plan;
  updateSection("resolution", resolution, (fragment) => renderAssessment(fragment, "Resolution", resolution, 5, { empty: "No resolution assessment is recorded." }));
  updateSection("plans", { plans: incident.plans, activity: incident.activity }, (fragment) => {
    const plans = [...list(incident.plans)].sort((left, right) => right.version - left.version);
    if (!plans.length) fragment.append(node("p", "No recovery plan recorded.", "empty"));
    for (const storedPlan of plans) fragment.append(renderPlan(storedPlan, list(incident.activity)));
  });
  updateSection("operations", incident.operations, (fragment) => {
    const operations = list(incident.operations);
    if (!operations.length) fragment.append(node("p", "No execution or verification result recorded.", "empty"));
    for (const result of operations) {
      const operation = result.operation ?? {};
      fragment.append(disclosure(`${label(operation.kind)} · ${label(result.status)}`, {
        plan_id: result.plan_id,
        version: result.version,
        operation_id: operation.operation_id,
        target: operation.target,
        submitted_at: result.submitted_at,
        result: result.result,
      }));
    }
    if (incident.verification_status) fragment.append(fieldsView([["Recovery verification", label(incident.verification_status)], ["Verification result", incident.verification_result ?? "See recorded operation results"]]));
  });
  updateSection("history", incident.events, (fragment) => {
    for (const event of list(incident.events)) fragment.append(disclosure(`Event ${display(event.event_id)} · ${display(event.timestamp)}`, event));
    if (!list(incident.events).length) fragment.append(node("p", "No captured events.", "empty"));
  });
  const evidence = list(incident.evidence).concat(list(incident.activity).filter((item) => item.kind === "agent_evidence" || item.kind === "evidence"));
  updateSection("evidence", { evidence, events: incident.events }, (fragment) => {
    for (const item of evidence) fragment.append(disclosure(`${label(item.kind ?? item.source)} · ${display(item.reference ?? item.evidence_id ?? item.timestamp)}`, item));
    for (const event of list(incident.events)) {
      if (event.metadata) fragment.append(disclosure(`Event metadata · ${display(event.event_id)}`, event.metadata));
    }
    if (!evidence.length && !list(incident.events).some((event) => event.metadata)) fragment.append(node("p", "No additional evidence is recorded.", "empty"));
  });
  updateSection("activity", incident.activity, (fragment) => {
    const activity = [...list(incident.activity)].reverse();
    for (const item of activity) fragment.append(disclosure(`${label(item.kind)} · ${display(item.timestamp ?? item.status ?? item.approved_at)}`, item));
    if (!activity.length) fragment.append(node("p", "No activity is recorded.", "empty"));
  });
  renderUsage(incident);
  renderActionArea(incident);
  syncPlanControls();
  byId("phoenix-session").textContent = incident.incident_id;
  if (incident.trace_url) byId("phoenix-link").href = incident.trace_url;
}

function renderActionArea(incident) {
  const area = byId("action-area");
  area.replaceChildren();
  const plan = latestPlan(incident.plans);
  if (state.busy) {
    area.append(actionButton(state.progressStatus ?? "Submitting…", () => {}, "primary"));
    area.lastElementChild.disabled = true;
    return;
  }
  if (["investigating", "resolving"].includes(incident.status)) {
    area.append(actionButton("Investigating…", () => {}, "primary"));
    area.lastElementChild.disabled = true;
    return;
  }
  if (incident.status === "executing" || incident.status === "approved") {
    area.append(actionButton("Executing…", () => {}, "primary"));
    area.lastElementChild.disabled = true;
    return;
  }
  if (incident.status === "verifying") {
    area.append(actionButton("Verifying…", () => {}, "primary"));
    area.lastElementChild.disabled = true;
    return;
  }
  if (plan && editableStatuses.has(plan.status)) {
    const status = plan.status === "needs_review" && plan.executable !== true ? "Manual review required" : "Awaiting approval";
    area.append(node("span", status, statusClass(plan.status)));
    return;
  }
  if (incident.status === "queued") {
    area.append(node("span", "Waiting for native retries to finish", "muted"));
    return;
  }
  if (incident.triage?.action === "skip") {
    area.append(node("span", "Triage recommends no remedial write", "muted"));
    return;
  }
  if (incident.status === "resolved") {
    area.append(node("span", "Recovery verified", "status status-resolved"));
    return;
  }
  if (["escalated", "stale", "skipped", "manual"].includes(incident.status)) {
    area.append(node("span", "Manual handling required", "muted"));
    return;
  }
  if (!targetComplete(incident.target)) {
    area.append(node("span", "An exact run and task target are required", "muted"));
    return;
  }
  const text = incident.triage ? "Prepare recovery plan" : "Resolve";
  area.append(actionButton(text, () => prepareResolution(incident), "primary"));
}

function syncPlanControls() {
  const plans = list(state.incident?.plans);
  for (const button of byId("plans").querySelectorAll("button[data-plan-id]")) {
    const plan = plans.find((item) => item.plan_id === button.dataset.planId && String(item.version) === button.dataset.planVersion);
    const latest = latestPlan(plans);
    const current = latest?.plan_id === plan?.plan_id && latest.version === plan?.version;
    const available = reviewActions(plan, current, byId("reviewer-name").value);
    button.disabled = state.busy || !available[button.dataset.action];
  }
}

async function selectIncident(incidentId) {
  state.selectedId = incidentId;
  state.detailKey += 1;
  state.incident = null;
  notice("message", "");
  notice("action-error", "");
  renderLists();
  byId("selected-incident").hidden = true;
  byId("empty-selection").hidden = false;
  byId("empty-selection").textContent = "Loading incident…";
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
  byId("cost-summary").textContent = `$${committed} committed · $${available} available of $${limit}`;
}

function updateCounts(incidents) {
  for (const tab of tabs) byId(`count-${tab}`).textContent = String(incidents.filter((incident) => incidentTab(incident) === tab).length);
}

async function refresh() {
  if (state.loading || state.busy) return;
  state.loading = true;
  const errors = [];
  try {
    const results = await Promise.allSettled([request("/incidents"), request("/budget")]);
    const [incidentsResult, budgetResult] = results;
    if (incidentsResult.status === "fulfilled") {
      const incidents = incidentsResult.value;
      if (!Array.isArray(incidents) || incidents.some((incident) => typeof incident?.incident_id !== "string")) {
        errors.push("The server returned an invalid incident list.");
      } else {
        state.incidents = incidents;
        updateCounts(incidents);
        state.selectedId = selectedIncidentId(state.selectedId, incidents, state.tab);
        renderLists();
        if (state.selectedId && incidents.some((incident) => incident.incident_id === state.selectedId)) {
          try { await refreshDetail(); } catch (error) { errors.push(error.message); }
        } else if (!incidents.length) {
          byId("empty-selection").textContent = "No incidents recorded.";
          byId("selected-incident").hidden = true;
          byId("empty-selection").hidden = false;
        }
      }
    } else errors.push(incidentsResult.reason.message);
    if (budgetResult.status === "fulfilled") {
      try { renderBudget(budgetResult.value); } catch (error) { errors.push(error.message); }
    } else {
      errors.push(budgetResult.reason.message);
      byId("budget").textContent = "UTC model budget unavailable";
      byId("cost-summary").textContent = "Cost and budget unavailable";
    }
    notice("error", errors.join("\n"));
    byId("connection-status").textContent = errors.length ? "Refresh failed. Retry when the service is available." : "Connected";
    if (!errors.length) {
      const time = new Intl.DateTimeFormat([], { hour: "2-digit", minute: "2-digit", second: "2-digit", timeZone: "UTC" }).format(new Date());
      byId("last-updated").textContent = `Updated ${time} UTC · every ${pollIntervalMs / 1000} seconds`;
    }
  } finally {
    state.loading = false;
  }
}

async function mutate(path, body, message, nextStatus) {
  if (state.busy) return;
  state.busy = true;
  state.progressStatus = nextStatus ?? "Submitting…";
  const focusedAction = byId("plans").contains(document.activeElement) ? document.activeElement.textContent : null;
  notice("action-error", "");
  notice("message", nextStatus ?? "Request in progress…");
  renderActionArea(state.incident ?? {});
  syncPlanControls();
  try {
    await request(path, body);
    notice("message", message);
    return true;
  } catch (error) {
    notice("action-error", error.message);
    notice("message", "The request did not complete. Refresh the record before you retry.");
    return false;
  } finally {
    state.busy = false;
    state.progressStatus = null;
    if (byId("plans").contains(document.activeElement)) document.activeElement.blur();
    await refresh();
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
  if (action === "reject" && !window.confirm("Reject this unapproved plan? Its history will remain available.")) return;
  const progress = action === "approve" ? "Submitting approval…" : action === "reject" ? "Rejecting plan…" : "Saving plan…";
  return mutate(`/plans/${encodeURIComponent(plan.plan_id)}/${action}`, body, messages[action], progress);
}

function prepareResolution(incident) {
  if (!targetComplete(incident.target)) return;
  const target = incident.target;
  const path = "/resolve";
  const message = "Resolution assessment returned. Review its plan before approval.";
  mutate(path, { incident_id: incident.incident_id, dag_id: target.dag_id, task_id: target.task_id, target }, message, "Investigating…");
}

function openResolveAgain(plan) {
  const dialog = byId("resolve-again-dialog");
  const key = `pipeline.resolve-again.${plan.plan_id}.${plan.version}`;
  let pending = null;
  try { pending = JSON.parse(sessionStorage.getItem(key) ?? "null"); } catch {}
  dialog.dataset.planId = plan.plan_id;
  dialog.dataset.version = String(plan.version);
  dialog.dataset.requestId = pending?.request_id ?? "";
  dialog.dataset.storageKey = key;
  dialog.dataset.feedback = pending?.reviewer_feedback ?? "";
  byId("reviewer-reason").value = dialog.dataset.feedback;
  byId("reviewer-reason").readOnly = Boolean(pending?.request_id);
  dialog.showModal();
  byId("reviewer-reason").focus();
}

async function resolveAgain() {
  const dialog = byId("resolve-again-dialog");
  const planId = dialog.dataset.planId;
  const version = Number(dialog.dataset.version);
  const reason = dialog.dataset.feedback || byId("reviewer-reason").value.trim();
  const requestId = dialog.dataset.requestId || crypto.randomUUID();
  const feedback = reason || null;
  dialog.dataset.requestId = requestId;
  dialog.dataset.feedback = reason;
  byId("reviewer-reason").readOnly = true;
  try {
    sessionStorage.setItem(dialog.dataset.storageKey, JSON.stringify({ request_id: requestId, reviewer_feedback: feedback }));
  } catch {}
  dialog.close("confirm");
  const completed = await mutate(`/plans/${encodeURIComponent(planId)}/resolve-again`, {
    version,
    request_id: requestId,
    reviewer_feedback: feedback,
  }, "New resolution investigation queued.", "Investigating…");
  if (completed) {
    try { sessionStorage.removeItem(dialog.dataset.storageKey); } catch {}
    dialog.dataset.requestId = "";
    dialog.dataset.feedback = "";
    byId("reviewer-reason").readOnly = false;
  }
}

function activateTab(tab, focus = false) {
  if (!tabs.includes(tab)) return;
  state.tab = tab;
  for (const button of document.querySelectorAll('[role="tab"]')) {
    const selected = button.dataset.tab === tab;
    button.setAttribute("aria-selected", String(selected));
    button.tabIndex = selected ? 0 : -1;
    if (selected && focus) button.focus();
  }
  byId("panel-workspace").setAttribute("aria-labelledby", `tab-${tab}`);
  byId("search-label").textContent = `Search ${tab === "confirmed" ? "confirmed resolutions" : tab + " incidents"}`;
  renderLists();
  const visible = filterIncidents(state.incidents, tab, currentSearch());
  const selectedVisible = visible.some((incident) => incident.incident_id === state.selectedId);
  if (!selectedVisible && visible.length) selectIncident(visible[0].incident_id).catch(() => {});
  else if (!visible.length) {
    state.selectedId = null;
    state.incident = null;
    byId("selected-incident").hidden = true;
    byId("empty-selection").hidden = false;
    byId("empty-selection").textContent = tab === "confirmed" ? "No verified recoveries are recorded." : tab === "approved" ? "No approved or active recoveries." : "No incidents match this view.";
  }
}

for (const button of document.querySelectorAll('[role="tab"]')) {
  button.addEventListener("click", () => activateTab(button.dataset.tab));
  button.addEventListener("keydown", (event) => {
    const index = tabs.indexOf(state.tab);
    let next = null;
    if (event.key === "ArrowRight") next = tabs[(index + 1) % tabs.length];
    if (event.key === "ArrowLeft") next = tabs[(index + tabs.length - 1) % tabs.length];
    if (event.key === "Home") next = tabs[0];
    if (event.key === "End") next = tabs[tabs.length - 1];
    if (next) {
      event.preventDefault();
      activateTab(next, true);
    }
  });
}

byId("incident-search").addEventListener("input", () => {
  renderLists();
  const visible = filterIncidents(state.incidents, state.tab, currentSearch());
  if (!visible.some((incident) => incident.incident_id === state.selectedId) && visible.length) {
    selectIncident(visible[0].incident_id).catch(() => {});
  }
});
byId("refresh").addEventListener("click", () => {
  notice("action-error", "");
  refresh();
});
byId("copy-incident-id").addEventListener("click", async () => {
  try {
    await navigator.clipboard.writeText(byId("incident-id").textContent);
    notice("message", "Incident ID copied.");
  } catch {
    notice("action-error", "The browser could not copy the incident ID.");
  }
});
byId("resolve-again-form").addEventListener("submit", (event) => {
  if (event.submitter?.value !== "confirm") return;
  event.preventDefault();
  resolveAgain();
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
  try { localStorage.setItem(pollStorageKey, String(pollIntervalMs)); } catch { /* The setting remains active until this page closes. */ }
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
  let savedInterval = null;
  try { savedInterval = localStorage.getItem(pollStorageKey); } catch { /* Use the server setting for this session. */ }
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
