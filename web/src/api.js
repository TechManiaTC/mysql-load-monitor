export class ApiError extends Error {
  constructor(status, code) {
    super(code);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
  }
}

async function request(path, options = {}) {
  const headers = {
    Accept: "application/json",
    ...options.headers,
  };
  if (options.body !== undefined) {
    headers["Content-Type"] = "application/json";
  }
  const response = await fetch(path, {
    credentials: "same-origin",
    cache: "no-store",
    ...options,
    headers,
  });
  const text = await response.text();
  let payload = null;
  if (text) {
    try {
      payload = JSON.parse(text);
    } catch {
      payload = null;
    }
  }
  if (!response.ok) {
    throw new ApiError(response.status, payload?.error || "request_failed");
  }
  return payload;
}

export function getSession() {
  return request("/api/session");
}

export function login(credentials) {
  return request("/api/session", {
    method: "POST",
    body: JSON.stringify(credentials),
  });
}

export function logout() {
  return request("/api/session", { method: "DELETE" });
}

export function getOverview() {
  return request("/api/overview");
}

function queryString(params = {}) {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== null && value !== "") {
      query.set(key, String(value));
    }
  }
  return query.size > 0 ? `?${query.toString()}` : "";
}

export function getEvents(params = {}) {
  return request(`/api/events${queryString(params)}`);
}

export function getEvent(eventId) {
  return request(`/api/events/${encodeURIComponent(eventId)}`);
}

export function getEventWindow(eventId, params = {}) {
  return request(
    `/api/events/${encodeURIComponent(eventId)}/window${queryString(params)}`,
  );
}

export function getEventSQL(eventId, params = {}) {
  return request(
    `/api/events/${encodeURIComponent(eventId)}/sql${queryString(params)}`,
  );
}

export function getEventSources(eventId, params = {}) {
  return request(
    `/api/events/${encodeURIComponent(eventId)}/sources${queryString(params)}`,
  );
}

export function getInstanceActive(instanceId) {
  return request(`/api/instances/${encodeURIComponent(instanceId)}/active`);
}

export function getInstanceRecent(instanceId) {
  return request(`/api/instances/${encodeURIComponent(instanceId)}/recent`);
}
