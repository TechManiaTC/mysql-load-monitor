const unitLabels = {
  cores: "核",
  count: "个",
  ratio: "%",
  "operations/second": "次/秒",
  "operations/operation": "次/操作",
  "rows/second": "行/秒",
  "rows/operation": "行/操作",
  "tables/second": "表/秒",
  "tables/operation": "表/操作",
  "errors/second": "错误/秒",
  "errors/operation": "错误/操作",
  milliseconds: "ms",
  nanoseconds: "ns",
  seconds: "秒",
  connections: "连接",
  threads: "线程",
  bytes: "字节",
  periods: "周期",
};

const provenanceLabels = {
  original: "原始样本",
  window_statistic: "窗口统计",
  downsampled_statistic: "降采样统计",
};

const gapReasonLabels = {
  sampling_gap: "采样空洞",
  post_window_pending: "后窗待补齐",
  window_start_truncated: "前窗起点截断",
  window_end_truncated: "现场终点截断",
  evidence_unavailable: "证据不可用",
  monotonic_regression: "单调时钟回退",
  process_restarted: "进程重启",
  boot_generation_changed: "主机代次变化",
  process_counter_regression: "进程计数回退",
  host_counter_regression: "主机计数回退",
  server_generation_changed: "数据库代次变化",
  capture_generation_changed: "采集代次变化",
  collection_failed: "采集失败",
  database_disconnected: "数据库断联",
  clock_uncertain: "时钟不确定",
  counter_regression: "计数回退",
  connection_refusal_regression: "拒绝连接计数回退",
  connection_refusal_counter_regression: "拒绝连接计数回退",
  innodb_io_counter_regression: "I/O 计数回退",
  sample_missing: "此刻缺样",
  capture_generation_changed: "采集代次变化",
  application_sampling_gap: "应用采样中断",
  application_monotonic_regression: "应用单调时钟回退",
  application_generation_changed: "应用代次变化",
  application_binding_changed: "应用绑定变化",
  application_binding_mismatch: "目标库绑定不一致",
  application_freshness_interrupted: "应用观测中断",
  application_disabled: "应用监控已关闭",
  application_evidence_unavailable: "应用证据不可用",
  application_metrics_incomplete: "应用指标缺项",
  application_hikari_missing: "连接池指标缺失",
  application_hikari_unavailable: "连接池指标不可用",
  application_hikari_freshness_never_available: "连接池从未可用",
  application_hikari_freshness_stale: "连接池指标过期",
  application_hikari_freshness_interrupted: "连接池采集中断",
  application_timeout: "应用探测超时",
  application_permission_denied: "应用探测权限拒绝",
  application_health_only: "应用仅开放健康检查",
  application_tomcat_missing: "Tomcat 指标缺失",
  application_tomcat_unavailable: "Tomcat 指标不可用",
  application_tomcat_freshness_never_available: "Tomcat 从未可用",
  application_tomcat_freshness_stale: "Tomcat 指标过期",
  application_tomcat_freshness_interrupted: "Tomcat 采集中断",
  application_http_missing: "HTTP 指标缺失",
  application_http_unavailable: "HTTP 指标不可用",
  application_http_freshness_never_available: "HTTP 从未可用",
  application_http_freshness_stale: "HTTP 指标过期",
  application_http_freshness_interrupted: "HTTP 采集中断",
  application_jvm_missing: "JVM 指标缺失",
  application_jvm_unavailable: "JVM 指标不可用",
  application_jvm_freshness_never_available: "JVM 从未可用",
  application_jvm_freshness_stale: "JVM 指标过期",
  application_jvm_freshness_interrupted: "JVM 采集中断",
};

const symptomLabels = {
  cpu: "CPU 持续异常",
  lock: "锁等待事件",
  connection: "连接压力事件",
  io: "I/O 压力事件",
  workload: "工作量变化事件",
  app_pool: "应用取连接受阻",
  app_threads: "应用请求线程压力",
  unknown: "资源异常事件",
};

export function formatDateTime(value) {
  if (!value) {
    return "—";
  }
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    return "—";
  }
  return new Intl.DateTimeFormat("zh-CN", {
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  }).format(date);
}

export function formatClock(value) {
  if (!value) {
    return "—";
  }
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    return "—";
  }
  return new Intl.DateTimeFormat("zh-CN", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  }).format(date);
}

export function formatNumber(value, maximumFractionDigits = 2) {
  if (
    value === null ||
    value === undefined ||
    !Number.isFinite(Number(value))
  ) {
    return "—";
  }
  return new Intl.NumberFormat("zh-CN", {
    maximumFractionDigits,
  }).format(Number(value));
}

export function unitLabel(unit) {
  return unitLabels[unit] || unit || "";
}

export function formatMetric(value, unit) {
  if (value === null || value === undefined || !Number.isFinite(Number(value))) {
    return "—";
  }
  if (unit === "ratio") {
    return `${formatNumber(Number(value) * 100, 1)}%`;
  }
  const digits =
    unit === "cores"
      ? 2
      : unit === "milliseconds" || unit === "seconds"
        ? 1
        : 2;
  const formatted = formatNumber(value, digits);
  const label = unitLabel(unit);
  return label ? `${formatted} ${label}` : formatted;
}

export function provenanceLabel(sample) {
  if (!sample) {
    return "无样本";
  }
  const base =
    provenanceLabels[sample.provenance] || sample.provenance || "未知口径";
  if (
    sample.downsampled ||
    sample.provenance === "downsampled_statistic" ||
    sample.aggregation === "bucket_summary"
  ) {
    return `${base} · 桶摘要`;
  }
  return base;
}

export function gapReasonLabel(reason) {
  return gapReasonLabels[reason] || reason || "缺样";
}

export function symptomLabel(value) {
  return symptomLabels[value] || value || "资源异常事件";
}

export function parseDetails(value) {
  if (!value) {
    return {};
  }
  if (typeof value === "object") {
    return value;
  }
  try {
    const parsed = JSON.parse(value);
    return parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

export function templateText(sample) {
  const details = parseDetails(sample?.details);
  const template =
    details?.template?.template ||
    sample?.labels?.template ||
    "";
  if (template) {
    return String(template);
  }
  if (sample?.labels?.digest) {
    return `摘要 ${sample.labels.digest}`;
  }
  return sample?.id || "未知模板";
}
