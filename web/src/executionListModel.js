function compactSQL(text) {
  return String(text || "")
    .trim()
    .toUpperCase()
    .replace(/\s+/g, " ")
    .replace(/\s*\.\s*/g, ".");
}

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
