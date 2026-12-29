import { NO_EVENT_ID } from "./eventState.js";

export const STATUS_FILTERS = [
  { key: "all", label: "全部", statuses: [] },
  { key: "abnormal", label: "异常", statuses: ["abnormal"] },
  { key: "normal", label: "正常", statuses: ["normal"] },
  { key: "offline", label: "失联/旧数据", statuses: ["offline", "stale"] },
  { key: "recovered", label: "最近恢复", statuses: ["recovered"] },
  {
    key: "never_sampled",
    label: "从未采样",
    statuses: ["never_sampled"],
  },
];

const filterStatuses = new Map(
  STATUS_FILTERS.map((filter) => [filter.key, new Set(filter.statuses)]),
);

function normalizedQuery(value) {
  return String(value ?? "").trim();
}

function matchesQuery(instance, query) {
  if (!query) {
    return true;
  }
  const needle = query.toLocaleLowerCase();
  return [instance?.alias, instance?.instance_number].some((value) =>
    String(value ?? "")
      .toLocaleLowerCase()
      .includes(needle),
  );
}

function matchesStatus(instance, status) {
  const allowed = filterStatuses.get(status);
  if (!allowed || allowed.size === 0) {
    return true;
  }
  return allowed.has(instance?.status);
}

export function filterInstances(
  instances,
  { query = "", status = "all" } = {},
) {
  const normalized = normalizedQuery(query);
  return (Array.isArray(instances) ? instances : []).filter(
    (instance) =>
      matchesQuery(instance, normalized) && matchesStatus(instance, status),
  );
}

export function statusCounts(instances, query = "") {
  const normalized = normalizedQuery(query);
  const matched = (Array.isArray(instances) ? instances : []).filter((instance) =>
    matchesQuery(instance, normalized),
  );
  return Object.fromEntries(
    STATUS_FILTERS.map((filter) => [
      filter.key,
      matched.filter((instance) => matchesStatus(instance, filter.key)).length,
    ]),
  );
}

export function resolveSelection(visibleInstances, selectedId) {
  const visible = Array.isArray(visibleInstances) ? visibleInstances : [];
  if (visible.length === 0) {
    return null;
  }
  const candidate = String(selectedId ?? "").trim();
  if (
    candidate &&
    visible.some((instance) => instance?.instance_id === candidate)
  ) {
    return candidate;
  }
  return visible[0]?.instance_id ?? null;
}

export function resolveOverviewEventTargets({
  selectedInstanceId = "",
  selectedEvent = null,
  events = [],
} = {}) {
  const instanceId = String(selectedInstanceId ?? "").trim();
  if (selectedEvent?.hrefId) {
    const unconfirmed = selectedEvent.kind === "unconfirmed";
    return {
      instanceId:
        instanceId ||
        String(selectedEvent?.event?.instance_id ?? "").trim(),
      diagnosisEventId: selectedEvent.hrefId,
      replayEventId: unconfirmed ? NO_EVENT_ID : selectedEvent.hrefId,
      replayAvailable: !unconfirmed,
    };
  }

  const candidates = (Array.isArray(events) ? events : []).filter(
    (event) =>
      event?.id &&
      (!instanceId || event.instance_id === instanceId),
  );
  const fallback =
    candidates.find((event) => event.state === "active") ||
    candidates.find((event) => event.state === "recovered") ||
    candidates[0] ||
    null;
  if (fallback) {
    return {
      instanceId: fallback.instance_id || instanceId,
      diagnosisEventId: fallback.id,
      replayEventId: fallback.id,
      replayAvailable: true,
    };
  }
  return {
    instanceId,
    diagnosisEventId: NO_EVENT_ID,
    replayEventId: NO_EVENT_ID,
    replayAvailable: false,
  };
}

export function parseOverviewSearch(search) {
  const params = new URLSearchParams(search || "");
  const rawStatus = String(params.get("status") || "all").trim();
  const status = filterStatuses.has(rawStatus) ? rawStatus : "all";
  return {
    query: String(params.get("q") || "").trim(),
    status,
    selectedId: String(params.get("instance") || "").trim(),
  };
}

export function buildOverviewHref(
  currentSearch,
  { query = "", status = "all", selectedId = "" } = {},
) {
  const params = new URLSearchParams(currentSearch || "");
  const normalized = normalizedQuery(query);
  if (normalized) {
    params.set("q", normalized);
  } else {
    params.delete("q");
  }
  if (filterStatuses.has(status) && status !== "all") {
    params.set("status", status);
  } else {
    params.delete("status");
  }
  const instanceId = String(selectedId ?? "").trim();
  if (instanceId) {
    params.set("instance", instanceId);
  } else {
    params.delete("instance");
  }
  const suffix = params.toString();
  return suffix ? `/?${suffix}` : "/";
}

export function buildEventHref(eventId, currentSearch, selectedId) {
  const params = new URLSearchParams(currentSearch || "");
  if (selectedId !== undefined) {
    const normalized = String(selectedId ?? "").trim();
    if (normalized) {
      params.set("instance", normalized);
    } else {
      params.delete("instance");
    }
  }
  const suffix = params.toString();
  return `/events/${encodeURIComponent(String(eventId))}${suffix ? `?${suffix}` : ""}`;
}

export function buildOverviewBackHref(currentSearch) {
  const suffix = new URLSearchParams(currentSearch || "").toString();
  return suffix ? `/?${suffix}` : "/";
}
