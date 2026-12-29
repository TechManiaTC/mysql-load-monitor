const VIEW_VALUES = new Set(["overview", "diagnosis", "replay"]);
const STATUS_VALUES = new Set([
  "all",
  "abnormal",
  "normal",
  "offline",
  "recovered",
  "never_sampled",
]);
const SQL_VIEW_VALUES = new Set(["current", "new"]);
const SAMPLE_SCOPES = new Set([
  "target_database",
  "other_database",
  "unknown",
]);

const SAFE_IDENTIFIER = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const SAFE_EVENT_TOKEN = /^[a-z0-9._-]{1,96}$/;
const SAFE_DATABASE = /^[A-Za-z0-9_-]{0,128}$/;
const SAFE_SAMPLE_ID = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const DIGEST = /^[0-9a-f]{32}$/;
const CURSOR = /^\d{1,13}$/;
const TIMESTAMP =
  /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})$/;

function hasControl(value) {
  return /[\u0000-\u001f\u007f]/.test(value);
}

function normalizeIdentifier(value) {
  if (typeof value !== "string" || value === "" || value !== value.trim()) {
    return "";
  }
  if (value.includes("..") || !SAFE_IDENTIFIER.test(value)) {
    return "";
  }
  return value;
}

function normalizeTimestamp(value) {
  if (typeof value !== "string") {
    return "";
  }
  const raw = value.trim();
  if (!TIMESTAMP.test(raw)) {
    return "";
  }
  const milliseconds = Date.parse(raw);
  if (!Number.isFinite(milliseconds)) {
    return "";
  }
  const date = new Date(milliseconds);
  const year = date.getUTCFullYear();
  if (year < 2000 || year > 2100) {
    return "";
  }
  return date.toISOString();
}

function normalizeTemplate(value) {
  if (typeof value !== "string") {
    return "";
  }
  const raw = value.trim();
  if (raw === "" || hasControl(raw)) {
    return "";
  }
  if (raw.startsWith("mysql-digest:")) {
    const digest = raw.slice("mysql-digest:".length).toLowerCase();
    return DIGEST.test(digest) ? `mysql-digest:${digest}` : "";
  }
  if (
    raw.startsWith("active-event:") ||
    raw.startsWith("wait-event:")
  ) {
    const normalized = raw.toLowerCase();
    const separator = normalized.indexOf(":");
    const token = normalized.slice(separator + 1);
    return SAFE_EVENT_TOKEN.test(token) ? normalized : "";
  }
  if (raw.startsWith("sample:")) {
    const token = raw.slice("sample:".length);
    return SAFE_SAMPLE_ID.test(token) ? raw : "";
  }
  const parts = raw.split("|");
  if (parts.length === 3) {
    const [scope, database, digestRaw] = parts;
    const digest = digestRaw.toLowerCase();
    if (
      SAMPLE_SCOPES.has(scope) &&
      SAFE_DATABASE.test(database) &&
      DIGEST.test(digest)
    ) {
      return `${scope}|${database}|${digest}`;
    }
  }
  return "";
}

function normalizeCursor(value) {
  const raw = String(value ?? "").trim();
  if (!CURSOR.test(raw)) {
    return "";
  }
  const numeric = Number(raw);
  if (!Number.isSafeInteger(numeric) || numeric > 1_000_000_000_000) {
    return "";
  }
  return String(numeric);
}

function normalizeQuery(value) {
  if (value === null || value === undefined) {
    return "";
  }
  const raw = String(value).trim();
  if (raw === "" || hasControl(raw)) {
    return "";
  }
  return Array.from(raw).length <= 128 ? raw : "";
}

function normalizeStatus(value) {
  const raw = String(value ?? "").trim();
  return STATUS_VALUES.has(raw) ? raw : "";
}

function normalizeSqlView(value) {
  const raw = String(value ?? "").trim();
  return SQL_VIEW_VALUES.has(raw) ? raw : "";
}

function emptyContext(view = "overview") {
  return {
    view,
    event: "",
    instance: "",
    from: "",
    to: "",
    at: "",
    template: "",
    cursor: "",
    sqlView: "",
    query: "",
    status: "",
  };
}

function firstNonEmpty(...values) {
  for (const value of values) {
    if (value !== undefined && value !== null && value !== "") {
      return value;
    }
  }
  return "";
}

function normalizeNavigationContext(input = {}) {
  const view = VIEW_VALUES.has(input.view) ? input.view : "overview";
  const result = emptyContext(view);
  result.instance = normalizeIdentifier(input.instance);
  result.query = normalizeQuery(firstNonEmpty(input.query, input.q));
  result.status = normalizeStatus(input.status);

  if (view === "overview") {
    return result;
  }

  result.event = normalizeIdentifier(firstNonEmpty(input.event, input.eventId));
  result.from = normalizeTimestamp(input.from);
  result.to = normalizeTimestamp(input.to);
  if (result.from && result.to && result.from >= result.to) {
    result.from = "";
    result.to = "";
  }
  result.at = normalizeTimestamp(firstNonEmpty(input.at, input.t));
  result.template = normalizeTemplate(
    firstNonEmpty(input.template, input.selected),
  );
  result.cursor = normalizeCursor(input.cursor);
  result.sqlView = normalizeSqlView(input.sqlView);
  return result;
}

function parsePath(pathname) {
  if (pathname === "/") {
    return { view: "overview", event: "" };
  }
  const segments = pathname.split("/");
  if (segments[1] !== "events" || segments.length < 3) {
    return null;
  }
  let rawEvent = segments[2];
  try {
    rawEvent = decodeURIComponent(rawEvent);
  } catch {
    return null;
  }
  const event = normalizeIdentifier(rawEvent);
  if (!event) {
    return null;
  }
  if (segments.length === 3) {
    return { view: "diagnosis", event };
  }
  if (segments.length === 4 && segments[3] === "replay") {
    return { view: "replay", event };
  }
  return null;
}

function splitUrl(input) {
  if (typeof input !== "string" || input === "" || input !== input.trim()) {
    return null;
  }
  if (
    hasControl(input) ||
    input.includes("\\") ||
    input.includes("#") ||
    !input.startsWith("/") ||
    input.startsWith("//")
  ) {
    return null;
  }
  const queryIndex = input.indexOf("?");
  const pathname = queryIndex >= 0 ? input.slice(0, queryIndex) : input;
  const search = queryIndex >= 0 ? input.slice(queryIndex + 1) : "";
  if (search.includes("?")) {
    return null;
  }
  return { pathname, search };
}

export function buildNavigationUrl(input = {}) {
  const context = normalizeNavigationContext(input);
  if (
    (context.view === "diagnosis" || context.view === "replay") &&
    !context.event
  ) {
    return "/";
  }

  let pathname = "/";
  if (context.view === "diagnosis") {
    pathname = `/events/${encodeURIComponent(context.event)}`;
  } else if (context.view === "replay") {
    pathname = `/events/${encodeURIComponent(context.event)}/replay`;
  }

  const params = new URLSearchParams();
  if (context.instance) {
    params.set("instance", context.instance);
  }
  if (context.from) {
    params.set("from", context.from);
  }
  if (context.to) {
    params.set("to", context.to);
  }
  if (context.at) {
    params.set("t", context.at);
  }
  if (context.template) {
    params.set("selected", context.template);
  }
  if (context.cursor) {
    params.set("cursor", context.cursor);
  }
  if (context.sqlView) {
    params.set("view", context.sqlView);
  }
  if (context.query) {
    params.set("q", context.query);
  }
  if (context.status) {
    params.set("status", context.status);
  }
  const search = params.toString();
  return search ? `${pathname}?${search}` : pathname;
}

export function parseNavigationUrl(input) {
  const split = splitUrl(input);
  if (!split) {
    return null;
  }
  const route = parsePath(split.pathname);
  if (!route) {
    return null;
  }

  const rawValues = new Map();
  const params = new URLSearchParams(split.search);
  for (const [key, value] of params) {
    if (!ALLOWED_QUERY_KEYS.has(key) || rawValues.has(key)) {
      return null;
    }
    if (hasControl(value)) {
      return null;
    }
    rawValues.set(key, value);
  }
  if (rawValues.has("t") && rawValues.has("at")) {
    return null;
  }
  if (rawValues.has("selected") && rawValues.has("template")) {
    return null;
  }

  const context = emptyContext(route.view);
  context.event = route.event;
  if (rawValues.has("instance")) {
    const instance = normalizeIdentifier(rawValues.get("instance"));
    if (!instance) {
      return null;
    }
    context.instance = instance;
  }

  for (const key of ["from", "to", "t", "at"]) {
    if (!rawValues.has(key)) {
      continue;
    }
    const timestamp = normalizeTimestamp(rawValues.get(key));
    if (!timestamp) {
      return null;
    }
    context[key === "from" || key === "to" ? key : "at"] = timestamp;
  }
  if (context.from && context.to && context.from >= context.to) {
    return null;
  }

  for (const key of ["selected", "template"]) {
    if (!rawValues.has(key)) {
      continue;
    }
    const template = normalizeTemplate(rawValues.get(key));
    if (!template) {
      return null;
    }
    context.template = template;
  }

  if (rawValues.has("cursor")) {
    const cursor = normalizeCursor(rawValues.get("cursor"));
    if (!cursor) {
      return null;
    }
    context.cursor = cursor;
  }
  if (rawValues.has("view")) {
    const sqlView = normalizeSqlView(rawValues.get("view"));
    if (!sqlView) {
      return null;
    }
    context.sqlView = sqlView;
  }
  if (rawValues.has("q")) {
    const query = normalizeQuery(rawValues.get("q"));
    if (!query) {
      return null;
    }
    context.query = query;
  }
  if (rawValues.has("status")) {
    const status = normalizeStatus(rawValues.get("status"));
    if (!status) {
      return null;
    }
    context.status = status;
  }

  if (route.view === "overview") {
    for (const key of [
      "from",
      "to",
      "at",
      "template",
      "cursor",
      "sqlView",
    ]) {
      if (context[key]) {
        return null;
      }
    }
  }
  return context;
}

export function safeReturnTo(input, fallback = "/") {
  const context = parseNavigationUrl(input);
  if (!context) {
    return fallback;
  }
  return buildNavigationUrl(context);
}

export function sanitizeNavigationUrl(input) {
  const split = splitUrl(input);
  if (!split) {
    return "/";
  }
  const route = parsePath(split.pathname);
  if (!route) {
    return "/";
  }

  const grouped = new Map();
  for (const [key, value] of new URLSearchParams(split.search)) {
    if (!ALLOWED_QUERY_KEYS.has(key)) {
      continue;
    }
    const existing = grouped.get(key) || [];
    existing.push(value);
    grouped.set(key, existing);
  }

  const singleValue = (key) => {
    const values = grouped.get(key);
    if (!values || values.length !== 1 || hasControl(values[0])) {
      return null;
    }
    return values[0];
  };

  const context = emptyContext(route.view);
  context.event = route.event;

  const instanceRaw = singleValue("instance");
  if (instanceRaw !== null) {
    context.instance = normalizeIdentifier(instanceRaw);
  }

  let fromRaw = singleValue("from");
  let toRaw = singleValue("to");
  if (grouped.has("from") && fromRaw === null) {
    fromRaw = null;
  }
  if (grouped.has("to") && toRaw === null) {
    toRaw = null;
  }
  const from = fromRaw === null ? "" : normalizeTimestamp(fromRaw);
  const to = toRaw === null ? "" : normalizeTimestamp(toRaw);
  if (from && to && from < to) {
    context.from = from;
    context.to = to;
  } else if (from && !to && toRaw === null && !grouped.has("to")) {
    context.from = from;
  } else if (to && !from && fromRaw === null && !grouped.has("from")) {
    context.to = to;
  }

  const hasT = grouped.has("t");
  const hasAt = grouped.has("at");
  if (!(hasT && hasAt)) {
    const rawAt = hasT ? singleValue("t") : singleValue("at");
    if (rawAt !== null) {
      context.at = normalizeTimestamp(rawAt);
    }
  }

  const hasSelected = grouped.has("selected");
  const hasTemplate = grouped.has("template");
  if (!(hasSelected && hasTemplate)) {
    const rawTemplate = hasSelected
      ? singleValue("selected")
      : singleValue("template");
    if (rawTemplate !== null) {
      context.template = normalizeTemplate(rawTemplate);
    }
  }

  const cursorRaw = singleValue("cursor");
  if (cursorRaw !== null) {
    context.cursor = normalizeCursor(cursorRaw);
  }
  const sqlViewRaw = singleValue("view");
  if (sqlViewRaw !== null) {
    context.sqlView = normalizeSqlView(sqlViewRaw);
  }
  const queryRaw = singleValue("q");
  if (queryRaw !== null) {
    context.query = normalizeQuery(queryRaw);
  }
  const statusRaw = singleValue("status");
  if (statusRaw !== null) {
    context.status = normalizeStatus(statusRaw);
  }

  return buildNavigationUrl(context);
}

export function buildLoginUrl(currentUrl) {
  const safe = sanitizeNavigationUrl(currentUrl);
  if (safe === "/") {
    return "/login";
  }
  return `/login?returnTo=${encodeURIComponent(safe)}`;
}

export function readReturnTo(search) {
  let raw = String(search ?? "");
  if (raw.startsWith("?")) {
    raw = raw.slice(1);
  }
  if (raw.includes("#") || hasControl(raw)) {
    return "/";
  }
  const params = new URLSearchParams(raw);
  const entries = [...params.entries()];
  if (entries.length === 0) {
    return "/";
  }
  if (entries.length !== 1 || entries[0][0] !== "returnTo") {
    return "/";
  }
  return safeReturnTo(entries[0][1], "/");
}

function strictCanonicalNavigationUrl(url) {
  const context = parseNavigationUrl(url);
  return context ? buildNavigationUrl(context) : "";
}

function canonicalNavigationTarget(url) {
  const split = splitUrl(url);
  if (!split) {
    return "";
  }
  if (split.pathname === "/login") {
    if (split.search === "") {
      return "/login";
    }
    const entries = [...new URLSearchParams(split.search).entries()];
    if (entries.length !== 1 || entries[0][0] !== "returnTo") {
      return "";
    }
    const target = safeReturnTo(entries[0][1], "");
    if (!target) {
      return "";
    }
    return target === "/"
      ? "/login"
      : `/login?returnTo=${encodeURIComponent(target)}`;
  }
  return strictCanonicalNavigationUrl(url);
}

export function replaceHistoryUrl(
  url,
  state = null,
  browser = globalThis.window,
) {
  const canonical = strictCanonicalNavigationUrl(url);
  if (!canonical || typeof browser?.history?.replaceState !== "function") {
    throw new Error("unsafe navigation url");
  }
  browser.history.replaceState(state, "", canonical);
  return canonical;
}

export function pushHistoryUrl(
  url,
  state = null,
  browser = globalThis.window,
) {
  const canonical = strictCanonicalNavigationUrl(url);
  if (!canonical || typeof browser?.history?.pushState !== "function") {
    throw new Error("unsafe navigation url");
  }
  browser.history.pushState(state, "", canonical);
  return canonical;
}

export function navigateToAppUrl(
  url,
  { replace = false, browser = globalThis.window } = {},
) {
  const canonical = canonicalNavigationTarget(url);
  if (!canonical) {
    throw new Error("unsafe navigation target");
  }
  const location = browser?.location;
  if (replace) {
    if (typeof location?.replace !== "function") {
      throw new Error("navigation unavailable");
    }
    location.replace(canonical);
  } else {
    if (typeof location?.assign !== "function") {
      throw new Error("navigation unavailable");
    }
    location.assign(canonical);
  }
  return canonical;
}

export function navigateToLogin(
  currentUrl,
  { replace = true, browser = globalThis.window } = {},
) {
  return navigateToAppUrl(buildLoginUrl(currentUrl), { replace, browser });
}

export function logoutToLogin(
  { replace = true, browser = globalThis.window } = {},
) {
  return navigateToAppUrl("/login", { replace, browser });
}

export function changeNavigationInstance(input, nextInstanceId) {
  const current = normalizeNavigationContext(input || {});
  const nextInstance = normalizeIdentifier(String(nextInstanceId ?? ""));
  if (nextInstance === current.instance) {
    return current;
  }
  return normalizeNavigationContext({
    view: "overview",
    instance: nextInstance,
    query: current.query,
    status: current.status,
  });
}

export function applyNavigationPatch(input, patch = {}) {
  const current = normalizeNavigationContext(input || {});
  if (Object.prototype.hasOwnProperty.call(patch, "instance")) {
    const nextInstance = normalizeIdentifier(String(patch.instance ?? ""));
    if (nextInstance !== current.instance) {
      return changeNavigationInstance(current, nextInstance);
    }
  }
  const merged = {
    ...current,
    ...patch,
  };
  if (
    Object.prototype.hasOwnProperty.call(patch, "selected") &&
    !Object.prototype.hasOwnProperty.call(patch, "template")
  ) {
    merged.template = patch.selected;
  }
  if (
    Object.prototype.hasOwnProperty.call(patch, "t") &&
    !Object.prototype.hasOwnProperty.call(patch, "at")
  ) {
    merged.at = patch.t;
  }
  return normalizeNavigationContext(merged);
}

const ALLOWED_QUERY_KEYS = new Set([
  "instance",
  "from",
  "to",
  "t",
  "at",
  "selected",
  "template",
  "cursor",
  "view",
  "q",
  "status",
]);
