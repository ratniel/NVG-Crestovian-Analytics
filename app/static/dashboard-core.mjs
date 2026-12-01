const approvedStatuses = new Set(["approved", "executing", "verifying"]);
const reviewStatuses = new Set(["pending_approval", "saved", "needs_review"]);
const policyOutcomes = new Set(["escalated", "manual", "rejected", "skipped", "stale"]);
const completedActions = new Set(["retry", "skip", "escalate"]);

function values(incident, key) {
  return Array.isArray(incident?.[key]) ? incident[key] : [];
}

function assessmentStopped(assessment) {
  return assessment?.investigation_status === "stopped" || assessment?.status === "stopped";
}

function assessmentProcessing(assessment) {
  return ["active", "running", "queued", "investigating"].includes(assessment?.investigation_status ?? assessment?.status);
}

function assessmentComplete(assessment) {
  if (assessment?.investigation_status !== undefined) return assessment.investigation_status === "completed";
  if (assessment?.status !== undefined) return ["complete", "completed"].includes(assessment.status);
  return completedActions.has(assessment?.action);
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

function incidentTarget(incident) {
  const eventTarget = incident?.latest_event?.target ?? values(incident, "events").at(-1)?.target ?? {};
  return { ...eventTarget, ...(incident?.target ?? {}) };
}

export function incidentRunLabel(incident) {
  const runId = incidentTarget(incident).run_id;
  if (typeof runId !== "string" || !runId.trim()) return "No run supplied";
  const timestamp = runId.match(/\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2})?(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})/)?.[0];
  const date = timestamp ? new Date(timestamp) : null;
  if (date && Number.isFinite(date.getTime())) {
    const formatted = new Intl.DateTimeFormat("en-US", {
      month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", hour12: false, timeZone: "UTC",
    }).format(date);
    return formatted + " UTC";
  }
  const compact = runId.length > 30 ? runId.slice(0, 12) + "…" + runId.slice(-12) : runId;
  return "Run " + compact;
}

export function incidentAttemptLabel(incident) {
  const attempt = incidentTarget(incident).observed_try_number;
  return Number.isInteger(attempt) && attempt >= 0 ? `Attempt ${attempt}` : "Attempt not supplied";
}

export function sortIncidentsNewestFirst(incidents) {
  return incidents
    .map((incident, index) => ({ incident, index, timestamp: latestTimestamp(incident) }))
    .sort((left, right) => right.timestamp - left.timestamp || left.index - right.index)
    .map(({ incident }) => incident);
}

export function incidentTab(incident) {
  const status = incident?.status;
  const triage = incident?.triage;
  const plans = values(incident, "plans");
  const latestPlan = incident?.selected_plan ?? [...plans].sort((left, right) => (right.version ?? 0) - (left.version ?? 0))[0];
  const planStatus = latestPlan?.status;

  if (status === "resolved") return "confirmed";
  if (approvedStatuses.has(status) || approvedStatuses.has(planStatus)) return "approved";
  if (reviewStatuses.has(planStatus) || values(incident, "plans").length > 0) return "triaged";
  if (incident?.resolution || status === "resolving" || ["pending_approval", "saved"].includes(status)) return "triaged";
  if (!assessmentStopped(triage) && assessmentComplete(triage)) return "triaged";
  if (policyOutcomes.has(status) || policyOutcomes.has(planStatus)) return "triaged";
  return "awaiting-triage";
}

export function incidentProgress(incident) {
  const status = incident?.status;
  const triage = incident?.triage;
  const resolution = incident?.resolution;
  const plans = values(incident, "plans");
  const plan = incident?.selected_plan ?? [...plans].sort((left, right) => (right.version ?? 0) - (left.version ?? 0))[0];
  const planStatus = plan?.status;
  const triageStopped = assessmentStopped(triage) || status === "stopped" && !resolution;
  const resolutionStopped = assessmentStopped(resolution) || status === "stopped" && Boolean(resolution);
  const policyOnly = !triage && (policyOutcomes.has(status) || policyOutcomes.has(planStatus));
  const triageNotRequired = policyOnly || Boolean(!triage && (resolution || plan || status === "resolving"));
  const triageProcessing = status === "investigating" || assessmentProcessing(triage);
  const triageComplete = !triageStopped && assessmentComplete(triage);
  let triageProgress = "Not started";
  if (triageStopped) triageProgress = "Stopped";
  else if (triageComplete) triageProgress = "Ready for review";
  else if (triageNotRequired) triageProgress = "Not required";
  else if (triageProcessing) triageProgress = "Processing";

  const resolutionNotRequired = policyOnly || ["skip", "escalate"].includes(triage?.action) || resolution?.action === "skip";
  const resolutionProcessing = ["resolving", "approved", "executing", "verifying"].includes(status)
    || approvedStatuses.has(planStatus)
    || assessmentProcessing(resolution);
  const resolutionReady = reviewStatuses.has(planStatus)
    || assessmentComplete(resolution) && (resolution?.action === "escalate" || status === "needs_review");
  let resolutionProgress = "Not started";
  if (status === "resolved") resolutionProgress = "Complete";
  else if (resolutionStopped) resolutionProgress = "Stopped";
  else if (resolutionReady) resolutionProgress = "Ready for review";
  else if (resolutionProcessing) resolutionProgress = "Processing";
  else if (resolutionNotRequired) resolutionProgress = "Not required";

  let statusLabel = "Awaiting triage";
  if (status === "resolved") statusLabel = "Resolved";
  else if (status === "native_retry") statusLabel = "Waiting for native retry";
  else if (status === "queued") statusLabel = "Queued";
  else if (triageStopped || resolutionStopped) statusLabel = "Stopped";
  else if (["investigating", "resolving"].includes(status)) statusLabel = "Investigating";
  else if (reviewStatuses.has(planStatus) || ["pending_approval", "saved"].includes(status)) statusLabel = "Ready for review";
  else if (approvedStatuses.has(status) || approvedStatuses.has(planStatus)) statusLabel = "Processing";
  else if (status === "needs_review" || status === "escalated") statusLabel = "Needs attention";
  else if (status === "manual") statusLabel = "Manual handling";
  else if (status === "skipped" || triage?.action === "skip") statusLabel = "Skipped";
  else if (status === "stale") statusLabel = "Stale event";
  else if (status === "rejected" || planStatus === "rejected") statusLabel = "Rejected";
  else if (triageComplete) statusLabel = "Triaged";

  return { status: statusLabel, triage: triageProgress, resolution: resolutionProgress };
}

export function filterIncidents(incidents, tab, search = "") {
  const query = search.trim().toLocaleLowerCase();
  return sortIncidentsNewestFirst(incidents).filter((incident) => {
    if (incidentTab(incident) !== tab) return false;
    if (!query) return true;
    const target = incidentTarget(incident);
    const searchable = [incident.incident_id, incidentPipelineName(incident), target.task_id, target.run_id]
      .filter((value) => typeof value === "string")
      .join(" ")
      .toLocaleLowerCase();
    return searchable.includes(query);
  });
}

export function selectedIncidentId(currentId, incidents, tab, search = "") {
  const selected = incidents.find((incident) => incident.incident_id === currentId);
  if (selected) return currentId;
  const visible = filterIncidents(incidents, tab, search);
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
