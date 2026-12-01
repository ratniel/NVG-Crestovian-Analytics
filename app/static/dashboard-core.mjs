const outcomeStatuses = new Set(["escalated", "manual", "rejected", "skipped", "stale"]);
const approvedStatuses = new Set(["approved", "executing", "verifying"]);
const unapprovedStatuses = new Set([
  "assessed",
  "investigating",
  "resolving",
  "needs_review",
  "pending_approval",
  "queued",
  "saved",
  "stopped",
]);

function values(incident, key) {
  return Array.isArray(incident?.[key]) ? incident[key] : [];
}

function latestTimestamp(incident) {
  const summaryTime = Date.parse(incident?.latest_event?.timestamp ?? "");
  if (Number.isFinite(summaryTime)) return summaryTime;
  const events = values(incident, "events");
  const eventTimes = events.map((event) => Date.parse(event?.timestamp)).filter(Number.isFinite);
  if (eventTimes.length) return Math.max(...eventTimes);
  const fallback = Date.parse(incident?.received_at ?? incident?.updated_at ?? "");
  return Number.isFinite(fallback) ? fallback : 0;
}

export function incidentPipelineName(incident) {
  return incident?.target?.dag_id ?? incident?.pipeline_id
    ?? incident?.latest_event?.pipeline_id ?? values(incident, "events").at(-1)?.pipeline_id
    ?? "Pipeline event";
}

export function sortIncidentsNewestFirst(incidents) {
  return incidents
    .map((incident, index) => ({ incident, index, timestamp: latestTimestamp(incident) }))
    .sort((left, right) => right.timestamp - left.timestamp || left.index - right.index)
    .map(({ incident }) => incident);
}

export function incidentTab(incident) {
  const status = incident?.status;
  const triageAction = incident?.triage?.action;
  const plans = values(incident, "plans");
  const latestPlan = incident?.selected_plan ?? [...plans].sort((left, right) => (right.version ?? 0) - (left.version ?? 0))[0];
  const planStatus = latestPlan?.status;

  if (status === "resolved") return "confirmed";
  if (approvedStatuses.has(status) || approvedStatuses.has(planStatus)) return "approved";
  if (["pending_approval", "saved", "needs_review"].includes(planStatus)
    || ["pending_approval", "resolving", "investigating"].includes(status)) return "unapproved";
  if (
    outcomeStatuses.has(status)
    || ["escalate", "skip"].includes(triageAction)
    || outcomeStatuses.has(planStatus)
  ) return "outcomes";
  if (unapprovedStatuses.has(status) || ["pending_approval", "saved", "needs_review"].includes(planStatus)) {
    return "unapproved";
  }
  return "unapproved";
}

export function filterIncidents(incidents, tab, search = "") {
  const query = search.trim().toLocaleLowerCase();
  return sortIncidentsNewestFirst(incidents).filter((incident) => {
    if (incidentTab(incident) !== tab) return false;
    if (!query) return true;
    const target = incident.target ?? {};
    const searchable = [incident.incident_id, incidentPipelineName(incident), target.task_id]
      .filter((value) => typeof value === "string")
      .join(" ")
      .toLocaleLowerCase();
    return searchable.includes(query);
  });
}

export function selectedIncidentId(currentId, incidents, tab, search = "") {
  const selected = incidents.find((incident) => incident.incident_id === currentId);
  if (selected && incidentTab(selected) === "outcomes") return currentId;
  const visible = filterIncidents(incidents, tab, search);
  if (currentId && visible.some((incident) => incident.incident_id === currentId)) return currentId;
  return visible[0]?.incident_id ?? null;
}

export function reviewActions(plan, isLatest, reviewerName = "") {
  const editableStatuses = new Set(["pending_approval", "saved", "needs_review"]);
  const planStored = typeof plan?.plan_id === "string" && Number.isInteger(plan.version) && plan.version > 0;
  const editable = isLatest && planStored && editableStatuses.has(plan?.status);
  const target = plan?.target ?? {};
  const targetComplete = ["airflow_instance", "dag_id", "run_id", "task_id"].every((key) => typeof target[key] === "string" && target[key].length > 0)
    && Number.isInteger(target.map_index)
    && target.map_index >= -1
    && Number.isInteger(target.observed_try_number)
    && target.observed_try_number >= 0;
  const operations = Array.isArray(plan?.operations) ? plan.operations : [];
  const operationsValid = operations.length > 0 && operations.every((operation) => {
    const operationTarget = operation.target ?? {};
    const exactTarget = ["airflow_instance", "dag_id", "run_id", "task_id"].every((key) => typeof operationTarget[key] === "string" && operationTarget[key].length > 0)
      && Number.isInteger(operationTarget.map_index)
      && operationTarget.map_index >= -1
      && Number.isInteger(operationTarget.observed_try_number)
      && operationTarget.observed_try_number >= 0;
    if (!exactTarget || !operation.operation_id) return false;
    if (operation.kind === "rerun_task") return Boolean(operation.expected_state);
    return operation.kind === "set_variable"
      && typeof operation.setting_key === "string"
      && typeof operation.new_value === "string"
      && (operation.setting_exists === false || (operation.setting_exists === true && typeof operation.expected_value === "string"));
  });
  const allowedToResolveAgain = ["pending_approval", "saved", "needs_review"].includes(plan?.status);
  const canExecute = editable && plan?.executable === true && targetComplete && operationsValid
    && (plan?.missing_evidence?.length ?? 0) === 0;
  return {
    save: editable,
    reject: editable,
    canExecute,
    approve: canExecute && reviewerName.trim().length > 0,
    resolveAgain: editable && allowedToResolveAgain,
  };
}
