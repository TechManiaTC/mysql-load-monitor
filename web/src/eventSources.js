const digestTemplatePattern = /^mysql-digest:[0-9a-f]{32}$/;
const activeTemplatePattern = /^active-event:[a-z0-9._-]{1,96}$/;
const allowedScopes = new Set([
  "",
  "target_database",
  "other_database",
  "unknown",
]);

export const EVENT_SOURCE_SCOPE_OPTIONS = [
  { value: "", label: "全部范围" },
  { value: "target_database", label: "目标库" },
  { value: "other_database", label: "其他库" },
  { value: "unknown", label: "未知范围" },
];

export function sourceTemplateId(identity) {
  if (!identity || typeof identity !== "object") {
    return "";
  }
  if (typeof identity.digest === "string") {
    const digest = identity.digest.trim().toLowerCase();
    const template = digest.startsWith("mysql-digest:")
      ? digest
      : `mysql-digest:${digest}`;
    if (digestTemplatePattern.test(template)) {
      return template;
    }
  }
  if (typeof identity.attribution_template_id === "string") {
    const template = identity.attribution_template_id.trim();
    if (activeTemplatePattern.test(template)) {
      return template;
    }
  }
  return "";
}

export function workloadRowKey(item, index = 0) {
  const identity =
    item?.template && typeof item.template === "object" ? item.template : {};
  const template = sourceTemplateId(identity) || `row-${index}`;
  return [
    identity.scope || "",
    identity.database || "",
    template,
  ].join("|");
}

export function normalizeSourceScope(value) {
  return allowedScopes.has(value) ? value : "";
}

export function defaultSourceScope(identity) {
  if (!identity || typeof identity !== "object") {
    return "";
  }
  return identity.scope === "target_database" ||
    identity.scope === "other_database"
    ? identity.scope
    : "";
}

export function createSourcePanel(scope = "") {
  return {
    open: false,
    loading: false,
    error: "",
    data: null,
    searchDraft: "",
    search: "",
    scope: normalizeSourceScope(scope),
    page: 1,
    pageSize: 5,
    requestSequence: 0,
  };
}

export function eventSourceRequestParams(template, panel) {
  return {
    template,
    search: panel?.search || "",
    scope: normalizeSourceScope(panel?.scope),
    page: panel?.page > 0 ? panel.page : 1,
    page_size: panel?.pageSize > 0 ? panel.pageSize : 5,
  };
}
