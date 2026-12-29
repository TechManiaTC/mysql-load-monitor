function compactSQL(text) {
  return String(text || "")
    .trim()
    .toUpperCase()
    .replace(/\s+/g, " ")
    .replace(/\s*\.\s*/g, ".");
}

export const DEFAULT_RECENT_FILTERS = Object.freeze({
  scopeFilter: "target_database",
  businessOnly: true,
  windowMinutes: 5,
  minElapsedMs: 0,
  query: "",
});

export function isClientHelperSQL(text) {
  const sql = compactSQL(text);
  if (!sql) return false;
  if (sql === "SET PROFILING = ?" || /^SET PROFILING\b/.test(sql)) return true;
  if (/^(?:DESCRIBE|DESC)\s+/.test(sql)) return true;
  if (/^SHOW (?:COLUMNS|FIELDS|DATABASES|TABLES|VARIABLES|STATUS|INDEX|INDEXES|KEYS|ENGINE|COLLATION|CHARSET|WARNINGS|ERRORS|PROCESSLIST)\b/.test(sql)) return true;
  if (/\bFROM INFORMATION_SCHEMA\.(?:PROFILING|TABLES|COLUMNS|SCHEMATA|STATISTICS|KEY_COLUMN_USAGE|TABLE_CONSTRAINTS)\b/.test(sql)) return true;
  return false;
}

export function isBusinessSQL(statement) {
  const text = typeof statement?.sql_text === "string" ? statement.sql_text.trim() : "";
  return statement?.sql_status === "available" && Boolean(text) && !isClientHelperSQL(text);
}

export function matchesRecentStatement(statement, filters = {}, now = Date.now()) {
  const config = { ...DEFAULT_RECENT_FILTERS, ...filters };
  if (
    config.scopeFilter !== "all" &&
    (statement?.scope || "unknown") !== config.scopeFilter
  ) {
    return false;
  }
  if (config.businessOnly && !isBusinessSQL(statement)) return false;
  const capturedAt = Date.parse(
    statement?.first_seen_at || statement?.observed_at || "",
  );
  if (!Number.isFinite(capturedAt)) return false;
  if (now - capturedAt > Number(config.windowMinutes) * 60_000) return false;
  const elapsed = Number(statement?.elapsed_ns);
  if (
    Number(config.minElapsedMs) > 0 &&
    (!Number.isFinite(elapsed) || elapsed < Number(config.minElapsedMs) * 1_000_000)
  ) {
    return false;
  }
  const needle = String(config.query || "").trim().toLowerCase();
  if (!needle) return true;
  const haystack = [
    statement?.sql_text || "",
    statement?.template_id || "",
  ]
    .join(" ")
    .toLowerCase();
  return haystack.includes(needle);
}

export function filterRecentStatements(statements, filters = {}, now = Date.now()) {
  return (statements || []).filter((statement) =>
    matchesRecentStatement(statement, filters, now),
  );
}
