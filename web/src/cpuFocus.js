const CPU_FOCUS_SCHEMA = "loadmon.cpu_focus.v1";

export const CPU_FOCUS_GROUP_LABELS = {
  current_sustained_execution_cpu: "当前消耗（采集末端）",
  event_sustained_execution_cpu: "事件消耗（确认时段）",
};

const confidenceLabels = {
  high: "高",
  medium: "中",
  low: "低",
  unknown: "未知",
};

const roleLabels = {
  pressure_source: "增压来源",
  affected_party: "疑似受影响",
  amplifier: "放大因素",
  unknown: "未知",
};

const findingLabels = {
  sustained_execution_cpu_observed: "持续执行 CPU",
  background_cpu_observed: "后台 CPU",
  collector_cpu_observed: "采集连接 CPU",
  unattributed_cpu_observed: "未归因 CPU",
  host_other_processes_observed: "主机其他进程占用",
  cgroup_throttling_observed: "cgroup 限流",
  host_other_processes_may_compete: "主机其他进程可能形成竞争",
  accounting_mismatch_observed: "对账误差",
};

const limitLabels = {
  host_competition_without_queue_evidence:
    "缺少运行队列/PSI，主机其他进程消耗不直接归因 SQL",
  cgroup_quota_is_ceiling_not_guarantee: "cgroup 配额是上限，不保证可用核数",
  background_cpu_not_foreground_sql: "后台 CPU 不归入前台 SQL",
  unmatched_cpu_remains_unattributed: "无法匹配的 CPU 保留在未归因",
  mapping_gap_prevents_execution_attribution:
    "映射缺口期间 CPU 保留在未归因",
  nested_ambiguity_prevents_attribution: "嵌套不明不重复归属 CPU",
  accounting_mismatch_pauses_unattributed_and_ratio:
    "对账误差超限，暂停未归因与解释比例",
  capacity_untrusted_utilization_unavailable: "容量不可信，不输出使用率",
  event_or_thread_change_prevents_attribution:
    "执行切换或线程复用不归属 CPU",
};

const evidenceLabels = {
  sustained_execution_cpu_match: "同一次持续执行 CPU 命中",
  sustained_execution_cpu_direct: "直接观察到持续执行 CPU",
  sustained_execution_cpu: "持续执行 CPU",
  direct_execution_cpu: "直接执行 CPU",
  waiting_execution_excluded: "等待中的执行不归入 CPU",
  observed_current_workload: "观察到当前已完成工作量",
  observed_positive_increment: "观察到工作量正增量",
  observed_workload_with_truncated_baseline: "基线截断时观察到当前工作量",
  workload_growth_observed: "观察到工作量增长",
  workload_growth_after_existing_overload: "晚于既有过载出现",
  candidate_and_cpu_windows_disjoint: "候选与 CPU 窗口不重叠",
  multiple_templates_common_co_movement: "多个模板共同涨落",
  indistinguishable_candidates: "候选不可区分",
  cpu_capacity_threshold: "达到可信容量阈值",
  cpu_near_core_backlog: "接近单核且存在运行积压",
  cpu_relative_growth: "相对健康基线显著增长",
};

const missingLabels = {
  cpu_focus_unavailable: "缺少冻结 CPU 证据",
  event_not_confirmed: "事件尚未确认",
  cpu_observation_missing: "缺少 CPU 观测",
  insufficient_cpu_samples: "CPU 样本不足，无法计算有效区间",
  attribution_interval_unavailable: "缺少可用的执行归属区间",
  attribution_mapping_or_time_gap: "归属映射或时间缺口",
  boot_id_unavailable: "缺少主机启动标识",
  boot_id_permission_denied: "主机启动标识权限不足",
  boot_id_invalid: "主机启动标识无效",
  clock_ticks_unavailable: "缺少内核时钟节拍",
  clock_ticks_permission_denied: "内核时钟节拍权限不足",
  clock_ticks_invalid: "内核时钟节拍无效",
  host_stat_unavailable: "主机 CPU 统计不可用",
  host_stat_permission_denied: "主机 CPU 统计权限不足",
  host_stat_invalid: "主机 CPU 统计无效",
  target_process_unavailable: "目标进程不可见",
  target_process_permission_denied: "目标进程权限不足",
  target_process_invalid: "目标进程记录无效",
  affinity_unavailable: "CPU 亲和性不可用",
  affinity_permission_denied: "CPU 亲和性权限不足",
  affinity_invalid: "CPU 亲和性无效",
  cgroup_unavailable: "cgroup 不可用",
  cgroup_permission_denied: "cgroup 权限不足",
  cgroup_quota_unavailable: "cgroup 配额不可用",
  cgroup_quota_permission_denied: "cgroup 配额权限不足",
  cgroup_quota_incomplete: "cgroup 配额不完整",
  cgroup_quota_invalid: "cgroup 配额无效",
  cgroup_throttling_unavailable: "cgroup 限流计数不可用",
  cgroup_throttling_permission_denied: "cgroup 限流计数权限不足",
  cgroup_throttling_invalid: "cgroup 限流计数无效",
  cpuset_unavailable: "cpuset 不可用",
  cpuset_permission_denied: "cpuset 权限不足",
  cpuset_invalid: "cpuset 无效",
  thread_directory_unavailable: "线程目录不可用",
  thread_directory_permission_denied: "线程目录权限不足",
  thread_stat_unavailable: "线程 CPU 统计不可用",
  thread_stat_permission_denied: "线程 CPU 统计权限不足",
  thread_stat_invalid: "线程 CPU 统计无效",
  schedstat_unavailable: "线程调度统计不可用",
  schedstat_permission_denied: "线程调度统计权限不足",
  schedstat_invalid: "线程调度统计无效",
  activity_unavailable: "活动快照不可用",
  activity_permission_denied: "活动快照权限不足",
  activity_invalid: "活动快照无效",
  wait_unavailable: "等待状态不可用",
  wait_permission_denied: "等待状态权限不足",
  wait_invalid: "等待状态无效",
  healthy_baseline_unavailable: "缺少健康基线",
  relative_share_unavailable: "无法计算正增量份额",
  workload_denominator_incomplete: "工作量分母不完整",
  digest_template_window_unavailable: "摘要模板窗口不可用",
  digest_time_gap: "摘要存在时间缺口",
  busy_thread_evidence_unavailable: "缺少繁忙线程证据",
  busy_thread_support_insufficient: "繁忙线程支持不足",
  common_query_on_cold_threads: "冷线程也常见",
  queue_evidence_unavailable: "缺少排队证据",
  earlier_pressure_source_unavailable: "缺少更早的压力来源",
  temporal_order_unavailable: "时间顺序不可确定",
  time_range_unavailable: "缺少有效时间范围",
  event_recovery_association_unavailable: "缺少恢复期关联证据",
  indistinguishable_candidates: "候选不可区分",
};

const flagLabels = {
  accounting_mismatch: "对账误差超限",
  capacity_changed: "容量在区间内变化",
  process_restarted: "进程重新启动",
  boot_generation_changed: "主机重新启动",
  process_counter_regression: "进程 CPU 计数回退",
  host_counter_regression: "主机 CPU 计数回退",
  throttling_counter_regression: "限流计数回退",
  monotonic_regression: "单调时钟回退",
  sampling_gap: "采样存在空洞",
  clock_tick_changed: "内核时钟节拍变化",
  mapping_drift: "线程映射漂移",
  no_os_tid: "缺少线程映射",
  activity_snapshot_missing: "活动快照缺失",
  nested_ambiguity: "嵌套执行不明",
  event_changed: "区间内执行切换",
  thread_identity_changed: "线程身份变化",
  thread_counter_regression: "线程 CPU 计数回退",
  thread_stat_fallback: "线程 CPU 使用 stat 量化回退",
  wait_snapshot_missing: "等待快照缺失",
  wait_ambiguity: "等待状态存在歧义",
};

const metricLabels = {
  attributed_execution_cpu_cores: "已归属执行 CPU（核）",
  completion_frequency: "每秒完成次数",
  average_duration_ms: "平均耗时",
  rows_examined_per_second: "每秒检查行数",
  rows_examined_per_completion: "每次检查行数",
  rows_sent_per_second: "每秒返回行数",
  rows_sent_per_completion: "每次返回行数",
  rows_affected_per_second: "每秒影响行数",
  rows_affected_per_completion: "每次影响行数",
  sort_rows_per_second: "每秒排序行数",
  sort_rows_per_completion: "每次排序行数",
  tmp_disk_tables_per_second: "每秒磁盘临时表",
  tmp_disk_tables_per_completion: "每次磁盘临时表",
  no_index_used_per_second: "每秒无索引执行",
  no_index_used_per_completion: "每次无索引执行",
  errors_per_second: "每秒错误数",
  errors_per_completion: "每次错误数",
};

const statusLabels = {
  ok: "可用",
  partial: "部分证据",
  unavailable: "证据不可用",
  invalid: "证据无效",
};

function finiteNumber(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}

export function formatCPUCores(value) {
  const number = finiteNumber(value);
  if (number === null) {
    return "未知";
  }
  return `${new Intl.NumberFormat("zh-CN", {
    maximumFractionDigits: 2,
  }).format(number)} 核`;
}

export function formatCPUPercent(value) {
  const number = finiteNumber(value);
  if (number === null) {
    return "未计算";
  }
  return `${new Intl.NumberFormat("zh-CN", {
    maximumFractionDigits: 1,
  }).format(number * 100)}%`;
}

export function formatCPUInteger(value) {
  const number = finiteNumber(value);
  if (number === null) {
    return "—";
  }
  return new Intl.NumberFormat("zh-CN", {
    maximumFractionDigits: 0,
  }).format(number);
}

export function formatCPUHours(value) {
  const number = finiteNumber(value);
  if (number === null) {
    return "未计算";
  }
  return new Intl.NumberFormat("zh-CN", {
    maximumFractionDigits: 3,
  }).format(number);
}

export function formatCPUDurationNS(value) {
  const number = finiteNumber(value);
  if (number === null || number < 0) {
    return "—";
  }
  if (number < 1_000) {
    return `${Math.round(number)} ns`;
  }
  if (number < 1_000_000) {
    return `${new Intl.NumberFormat("zh-CN", {
      maximumFractionDigits: 1,
    }).format(number / 1_000)} μs`;
  }
  if (number < 1_000_000_000) {
    return `${new Intl.NumberFormat("zh-CN", {
      maximumFractionDigits: 2,
    }).format(number / 1_000_000)} ms`;
  }
  return `${new Intl.NumberFormat("zh-CN", {
    maximumFractionDigits: 2,
  }).format(number / 1_000_000_000)} s`;
}

export function cpuFocusConfidenceLabel(value) {
  return confidenceLabels[value] || value || "未知";
}

export function cpuFocusRoleLabel(value) {
  return roleLabels[value] || value || "未知";
}

export function cpuFocusEvidenceLevelLabel(value) {
  return confidenceLabels[value] || value || "未知";
}

export function cpuFocusFindingLabel(code) {
  return findingLabels[code] || code || "CPU 证据";
}

export function cpuFocusLimitLabel(code) {
  return limitLabels[code] || code || "限制";
}

export function cpuFocusEvidenceLabel(code) {
  return evidenceLabels[code] || missingLabels[code] || code || "证据";
}

export function cpuFocusMissingLabel(code) {
  return missingLabels[code] || code || "未知缺失";
}

export function cpuFocusFlagLabel(code) {
  return flagLabels[code] || cpuFocusMissingLabel(code);
}

export function cpuFocusMetricLabel(code) {
  return metricLabels[code] || code || "指标";
}

export function cpuFocusStatusLabel(focus) {
  const status = focus?.quality?.status;
  return statusLabels[status] || status || "证据未知";
}

export function cpuFocusTemplateKey(identity) {
  if (!identity || typeof identity !== "object") {
    return "";
  }
  if (typeof identity.digest === "string" && identity.digest.trim() !== "") {
    return `mysql-digest:${identity.digest.trim().toLowerCase()}`;
  }
  if (
    typeof identity.attribution_template_id === "string" &&
    identity.attribution_template_id.trim() !== ""
  ) {
    return identity.attribution_template_id.trim();
  }
  if (typeof identity.template === "string" && identity.template.trim() !== "") {
    return identity.template.trim();
  }
  return "";
}

export function cpuFocusTemplateLabel(identity) {
  if (!identity || typeof identity !== "object") {
    return "未知模板";
  }
  if (typeof identity.template === "string" && identity.template !== "") {
    return identity.template;
  }
  if (
    typeof identity.attribution_template_id === "string" &&
    identity.attribution_template_id !== ""
  ) {
    return identity.attribution_template_id;
  }
  const key = cpuFocusTemplateKey(identity);
  return key || "未知模板";
}

export function cpuFocusAvailable(focus) {
  if (!focus || typeof focus !== "object") {
    return false;
  }
  if (focus.schema_version !== CPU_FOCUS_SCHEMA) {
    return false;
  }
  if (focus.event || focus.current) {
    return true;
  }
  return false;
}

export function cpuFocusGroup(focus, id) {
  const groups = Array.isArray(focus?.candidate_groups)
    ? focus.candidate_groups
    : [];
  return groups.find((group) => group?.id === id) || null;
}

export function cpuFocusCandidateBadges(candidate) {
  const badges = [];
  if (Number.isFinite(Number(candidate?.rank)) && Number(candidate.rank) > 0) {
    badges.push(`排名 ${Number(candidate.rank)}`);
  }
  if (candidate?.tied) {
    badges.push(`并列 ${Number(candidate.tie_size) || 1}`);
  }
  if (candidate?.crosses_top_three_boundary) {
    badges.push("跨前三边界");
  }
  if (candidate?.evidence_level) {
    badges.push(`证据 ${cpuFocusEvidenceLevelLabel(candidate.evidence_level)}`);
  }
  return badges;
}

export function cpuFocusFindingText(finding) {
  if (!finding || typeof finding !== "object") {
    return "";
  }
  const parts = [cpuFocusFindingLabel(finding.code)];
  if (finiteNumber(finding.cores) !== null) {
    parts.push(formatCPUCores(finding.cores));
  }
  if (finiteNumber(finding.count) !== null) {
    parts.push(`${formatCPUInteger(finding.count)} 次`);
  }
  if (finiteNumber(finding.duration_ns) !== null) {
    parts.push(formatCPUDurationNS(finding.duration_ns));
  }
  return parts.join(" · ");
}

export function cpuFocusEvidenceText(item) {
  if (!item || typeof item !== "object") {
    return "";
  }
  const parts = [cpuFocusEvidenceLabel(item.code)];
  if (item.metric) {
    parts.push(cpuFocusMetricLabel(item.metric));
  }
  const value = finiteNumber(item.value);
  if (value !== null) {
    parts.push(
      new Intl.NumberFormat("zh-CN", {
        maximumFractionDigits: 4,
      }).format(value),
    );
  }
  if (item.window_id) {
    parts.push(`窗口 ${item.window_id}`);
  }
  return parts.join(" · ");
}

export function unshownUnknownCandidates(focus) {
  const shown = new Set();
  const groups = Array.isArray(focus?.candidate_groups)
    ? focus.candidate_groups
    : [];
  for (const group of groups) {
    const candidates = Array.isArray(group?.candidates) ? group.candidates : [];
    for (const candidate of candidates) {
      shown.add(
        [
          group?.id || "",
          cpuFocusTemplateKey(candidate?.template),
          Number(candidate?.rank) || 0,
        ].join("|"),
      );
    }
  }
  const unknowns = Array.isArray(focus?.unknown_candidates)
    ? focus.unknown_candidates
    : [];
  return unknowns.filter((item) => {
    if (!item || typeof item !== "object") {
      return false;
    }
    const key = [
      item.group || "",
      cpuFocusTemplateKey(item.candidate?.template),
      Number(item.candidate?.rank) || 0,
    ].join("|");
    return !shown.has(key);
  });
}
