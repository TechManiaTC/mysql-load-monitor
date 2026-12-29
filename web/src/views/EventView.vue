<script setup>
import { computed, onMounted, reactive, ref } from "vue";
import {
  Activity,
  ArrowDown,
  ArrowLeft,
  ArrowUp,
  CheckCircle2,
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  ChevronUp,
  CircleAlert,
  Cpu,
  Database,
  FileText,
  Gauge,
  HelpCircle,
  History,
  LayoutGrid,
  LogOut,
  Pin,
  RefreshCw,
  Rewind,
  Search,
  ShieldCheck,
  UserRound,
  XCircle,
} from "@lucide/vue";
import {
  getEvent,
  getEventSQL,
  getEventSources,
  getSession,
  logout,
} from "../api";
import ApplicationPoolPanel from "../components/ApplicationPoolPanel.vue";
import ConnectionIOPanel from "../components/ConnectionIOPanel.vue";
import CpuEvidencePanel from "../components/CpuEvidencePanel.vue";
import LockChainPanel from "../components/LockChainPanel.vue";
import {
  classifyEventFailure,
  eventPrimaryPanel,
  isNoEventId,
  resolveEmptyEventState,
  resolveEventRecordFailure,
} from "../eventState";
import {
  applyNavigationPatch,
  buildNavigationUrl,
  logoutToLogin,
  navigateToLogin,
  parseNavigationUrl,
  replaceHistoryUrl,
  sanitizeNavigationUrl,
} from "../navigation";
import {
  EVENT_SOURCE_SCOPE_OPTIONS,
  createSourcePanel,
  defaultSourceScope,
  eventSourceRequestParams,
  normalizeSourceScope,
  sourceTemplateId,
  workloadRowKey,
} from "../eventSources";
import {
  jointConclusionLabel,
  jointConfidenceLabel,
  jointEvidenceLabel,
  jointIntervalKindLabel,
  jointOrderLabel,
  jointSideLabel,
  jointSideStateLabel,
  jointSignalLabel,
} from "../jointPresentation";

const props = defineProps({
  eventId: {
    type: String,
    required: true,
  },
});

const initialUrl = `${window.location.pathname}${window.location.search}`;
const safeInitialUrl = sanitizeNavigationUrl(initialUrl);
if (safeInitialUrl !== initialUrl) {
  try {
    replaceHistoryUrl(safeInitialUrl);
  } catch {
    // Browser history may be unavailable in a restricted embedding.
  }
}
const parsedNavigation = parseNavigationUrl(safeInitialUrl);
const navigationContext = ref({
  ...(parsedNavigation || {
    instance: "",
    from: "",
    to: "",
    at: "",
    template: "",
    cursor: "",
    sqlView: "",
    query: "",
    status: "",
  }),
  view: "diagnosis",
  event: props.eventId,
});
const emptyState = computed(() =>
  isNoEventId(props.eventId)
    ? resolveEmptyEventState("diagnosis", navigationContext.value.instance)
    : null,
);
const canonicalInitialUrl = buildNavigationUrl(navigationContext.value);
if (
  canonicalInitialUrl !==
    `${window.location.pathname}${window.location.search}` &&
  canonicalInitialUrl.startsWith("/events/")
) {
  try {
    replaceHistoryUrl(canonicalInitialUrl);
  } catch {
    // URL synchronization is optional for restricted browsers.
  }
}

const session = ref(null);
const detail = ref(null);
const loading = ref(true);
const notFound = ref(false);
const accessFailure = ref(null);
const logoutError = ref("");
const loggingOut = ref(false);
const workload = ref(null);
const workloadLoading = ref(false);
const workloadError = ref("");
const workloadView = ref(navigationContext.value.sqlView || "current");
const workloadMetric = ref("completion_frequency");
const workloadDirection = ref("desc");
const workloadSearchDraft = ref("");
const workloadSearch = ref("");
const workloadPage = ref(1);
const workloadPageSize = 10;
let workloadRequestSequence = 0;
const sourcePanels = reactive({});

const eventDocument = computed(() => detail.value?.event || null);
const observation = computed(() => detail.value?.observation || null);
const current = computed(() => detail.value?.current || null);
const confirmed = computed(
  () => detail.value?.confirmed === true && eventDocument.value !== null,
);
const connectionHistory = computed(
  () => eventDocument.value?.history?.connection || null,
);
const ioHistory = computed(() => eventDocument.value?.history?.io || null);
const connectionSnapshot = computed(
  () =>
    connectionHistory.value?.selected ||
    connectionHistory.value?.latest ||
    observation.value?.connection ||
    null,
);
const ioSnapshot = computed(
  () =>
    ioHistory.value?.selected ||
    ioHistory.value?.latest ||
    observation.value?.io ||
    null,
);
const observationConnectionAbnormal = computed(() => {
  const value = observation.value?.connection?.connection;
  if (!value) {
    return false;
  }
  return (
    (value.connection_utilization !== null &&
      value.connection_utilization !== undefined &&
      Number(value.connection_utilization) >= 0.9) ||
    (value.connection_refusal_state === "increased" &&
      Number(value.connection_refusal_delta || 0) > 0)
  );
});
const observationIOAbnormal = computed(
  () =>
    Boolean(observation.value?.io?.io?.synchronized_evidence) ||
    observation.value?.io?.io?.state === "elevated",
);
const instanceID = computed(
  () =>
    eventDocument.value?.instance_id ||
    observation.value?.instance_id ||
    current.value?.instance_id ||
    "—",
);
const hasNavigationContext = computed(
  () =>
    Boolean(navigationContext.value.instance) ||
    Boolean(navigationContext.value.from) ||
    Boolean(navigationContext.value.to) ||
    Boolean(navigationContext.value.at) ||
    Boolean(navigationContext.value.template) ||
    Boolean(navigationContext.value.cursor),
);
const contextTimeRange = computed(() => {
  const from = navigationContext.value.from
    ? formatDateTime(navigationContext.value.from)
    : "最早可用";
  const to = navigationContext.value.to
    ? formatDateTime(navigationContext.value.to)
    : "最新可用";
  return `${from} 至 ${to}`;
});
const overviewHref = computed(() =>
  buildNavigationUrl({
    ...navigationContext.value,
    view: "overview",
    event: "",
  }),
);
const diagnosisHref = computed(() =>
  buildNavigationUrl({
    ...navigationContext.value,
    view: "diagnosis",
    event: props.eventId,
  }),
);
const replayHref = computed(() =>
  buildNavigationUrl({
    ...navigationContext.value,
    view: "replay",
    event: props.eventId,
  }),
);
const headingTitle = computed(() => {
  if (!confirmed.value) {
    if (observation.value?.lock) {
      return "锁等待尚未确认";
    }
    if (observationIOAbnormal.value) {
      return "I/O 压力尚未确认";
    }
    if (observationConnectionAbnormal.value) {
      return "连接压力尚未确认";
    }
    if (currentApplication.value && !current.value?.cpu?.observed_at) {
      return "应用异常尚未确认";
    }
    return "资源异常尚未确认";
  }
  if (eventDocument.value?.symptom === "cpu") {
    return "CPU 持续异常";
  }
  if (eventDocument.value?.symptom === "lock") {
    return "锁等待阻塞";
  }
  if (eventDocument.value?.symptom === "connection") {
    return "数据库连接压力";
  }
  if (eventDocument.value?.symptom === "io") {
    return "数据库 I/O 压力";
  }
  if (eventDocument.value?.symptom === "app_pool") {
    return "应用取连接受阻";
  }
  if (eventDocument.value?.symptom === "app_threads") {
    return "应用请求线程压力";
  }
  return "资源异常事件";
});
const stateLabel = computed(() => {
  if (!confirmed.value) {
    return observation.value?.state === "short_peak"
      ? "尚未确认 · 短峰观察"
      : "尚未确认 · 观察中";
  }
  return eventDocument.value?.state === "active" ? "当前事件" : "历史事件";
});
const stateClass = computed(() => {
  if (!confirmed.value) {
    return "state-unconfirmed";
  }
  return eventDocument.value?.state === "active"
    ? "state-active"
    : "state-recovered";
});
const roleGroups = computed(() => {
  const roles = eventDocument.value?.history?.roles || {};
  const groups = [
    {
      key: "pressure_sources",
      label: "增压来源",
      items: Array.isArray(roles.pressure_sources)
        ? roles.pressure_sources
        : [],
    },
    {
      key: "affected_parties",
      label: "疑似受影响",
      items: Array.isArray(roles.affected_parties)
        ? roles.affected_parties
        : [],
    },
    {
      key: "amplifiers",
      label: "放大因素",
      items: Array.isArray(roles.amplifiers) ? roles.amplifiers : [],
    },
    {
      key: "unknown",
      label: "未知与保留",
      items: Array.isArray(roles.unknown) ? roles.unknown : [],
    },
  ];
  return groups.filter((group) => group.items.length > 0);
});
const evidence = computed(() => {
  const value = eventDocument.value?.history?.evidence || {};
  return {
    facts: Array.isArray(value.facts) ? value.facts : [],
    inferences: Array.isArray(value.inferences) ? value.inferences : [],
    counterevidence: Array.isArray(value.counterevidence)
      ? value.counterevidence
      : [],
    missing: Array.isArray(value.missing) ? value.missing : [],
  };
});
const unknowns = computed(() => {
  const value = eventDocument.value?.history?.unknowns || {};
  return {
    notProvidedStreams: Array.isArray(value.not_provided_streams)
      ? value.not_provided_streams
      : [],
    rankingCandidates: Array.isArray(value.ranking_candidates)
      ? value.ranking_candidates
      : [],
  };
});
const currentCPU = computed(
  () => current.value?.cpu || observation.value?.cpu || {},
);
const historyCPU = computed(() => eventDocument.value?.history?.cpu || {});
const cpuFocus = computed(
  () => eventDocument.value?.history?.cpu_focus || null,
);
const branches = computed(() =>
  Array.isArray(eventDocument.value?.branches)
    ? eventDocument.value.branches
    : [],
);
const lockHistory = computed(() => eventDocument.value?.history?.lock || null);
const lockSnapshot = computed(
  () =>
    lockHistory.value?.selected ||
    lockHistory.value?.latest ||
    observation.value?.lock ||
    null,
);
const lockBranch = computed(
  () => branches.value.find((branch) => branch.kind === "lock") || null,
);
const connectionBranch = computed(
  () => branches.value.find((branch) => branch.kind === "connection") || null,
);
const ioBranch = computed(
  () => branches.value.find((branch) => branch.kind === "io") || null,
);
const hasLockContext = computed(
  () => lockSnapshot.value !== null || lockBranch.value !== null,
);
const hasConnectionIOContext = computed(
  () =>
    connectionSnapshot.value !== null ||
    ioSnapshot.value !== null ||
    connectionBranch.value !== null ||
    ioBranch.value !== null,
);
const primaryPanel = computed(() =>
  eventPrimaryPanel(eventDocument.value?.symptom),
);
const workloadItems = computed(() =>
  Array.isArray(workload.value?.items) ? workload.value.items : [],
);
const workloadDiagnostics = computed(() => {
  const quality = workload.value?.quality || {};
  const flags = [
    ...(quality.digest?.flags || []),
    ...(quality.ranking?.flags || []),
    ...(quality.source?.flags || []),
  ];
  const missing = [
    ...(workload.value?.missing || []),
    ...(quality.digest?.missing || []),
    ...(quality.ranking?.missing || []),
    ...(quality.source?.missing || []),
  ];
  return {
    flags: [...new Set(flags)],
    missing: [...new Set(missing)],
  };
});
const workloadUnavailable = computed(() =>
  (workload.value?.missing || []).includes("sql_workload_unavailable"),
);

const workloadRateMetricOptions = [
  { value: "completion_frequency", label: "每秒完成次数" },
  { value: "rows_examined_per_second", label: "每秒检查行数" },
  { value: "rows_sent_per_second", label: "每秒返回行数" },
  { value: "rows_affected_per_second", label: "每秒影响行数" },
  { value: "sort_rows_per_second", label: "每秒排序行数" },
  { value: "tmp_disk_tables_per_second", label: "每秒落盘临时表" },
  { value: "no_index_used_per_second", label: "每秒无索引执行" },
  { value: "errors_per_second", label: "每秒错误数" },
];
const workloadCurrentMetricOptions = [
  ...workloadRateMetricOptions,
  { value: "average_duration_ms", label: "平均耗时" },
  { value: "rows_examined_per_completion", label: "每次检查行数" },
  { value: "rows_sent_per_completion", label: "每次返回行数" },
  { value: "rows_affected_per_completion", label: "每次影响行数" },
  { value: "sort_rows_per_completion", label: "每次排序行数" },
  { value: "tmp_disk_tables_per_completion", label: "每次落盘临时表" },
  { value: "no_index_used_per_completion", label: "每次无索引执行" },
  { value: "errors_per_completion", label: "每次错误数" },
];
const workloadNewMetricOptions = [
  { value: "rank", label: "诊断排序" },
  ...workloadRateMetricOptions,
];
const activeWorkloadMetricOptions = computed(() =>
  workloadView.value === "new"
    ? workloadNewMetricOptions
    : workloadCurrentMetricOptions,
);
const workloadPrimaryMetrics = [
  { key: "completion_frequency", label: "完成次数" },
  { key: "average_duration_ms", label: "平均耗时" },
  { key: "rows_examined_per_second", label: "检查行数 / 秒" },
  { key: "rows_examined_per_completion", label: "检查行数 / 次" },
];
const workloadSecondaryMetrics = [
  { key: "sort_rows_per_second", label: "排序行数 / 秒" },
  { key: "sort_rows_per_completion", label: "排序行数 / 次" },
  { key: "tmp_disk_tables_per_second", label: "落盘临时表 / 秒" },
  { key: "tmp_disk_tables_per_completion", label: "落盘临时表 / 次" },
  { key: "no_index_used_per_second", label: "无索引执行 / 秒" },
  { key: "no_index_used_per_completion", label: "无索引执行 / 次" },
  { key: "errors_per_second", label: "错误 / 秒" },
  { key: "errors_per_completion", label: "错误 / 次" },
  { key: "rows_sent_per_second", label: "返回行数 / 秒" },
  { key: "rows_sent_per_completion", label: "返回行数 / 次" },
  { key: "rows_affected_per_second", label: "影响行数 / 秒" },
  { key: "rows_affected_per_completion", label: "影响行数 / 次" },
];

const currentApplication = computed(
  () =>
    current.value?.application ||
    eventDocument.value?.history?.application?.reading ||
    null,
);
const applicationHistory = computed(
  () => eventDocument.value?.history?.application || null,
);
const displayedApplication = computed(() => {
  if (
    confirmed.value &&
    eventDocument.value?.state === "recovered" &&
    applicationHistory.value?.reading
  ) {
    return applicationHistory.value.reading;
  }
  return currentApplication.value || applicationHistory.value?.reading || null;
});
const joint = computed(
  () => eventDocument.value?.history?.joint || null,
);
const jointSideItems = computed(() => {
  if (!joint.value) {
    return [];
  }
  return [
    {
      key: "database",
      label: jointSideLabel("database"),
      side: joint.value.database || {},
    },
    {
      key: "application",
      label: jointSideLabel("application"),
      side: joint.value.application || {},
    },
  ];
});
const jointIntervals = computed(() =>
  Array.isArray(joint.value?.intervals)
    ? joint.value.intervals
    : [],
);
const jointEvidenceItems = computed(() => {
  if (!joint.value) {
    return [];
  }
  return [
    ...(joint.value.facts || []).map((item) => ({
      ...item,
      role: "fact",
    })),
    ...(joint.value.inferences || []).map((item) => ({
      ...item,
      role: "inference",
    })),
  ];
});
const jointCounterevidence = computed(() =>
  Array.isArray(joint.value?.counterevidence)
    ? joint.value.counterevidence
    : [],
);
const jointMissing = computed(() =>
  Array.isArray(joint.value?.missing) ? joint.value.missing : [],
);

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
const symptomLabels = {
  cpu: "CPU 症状",
  lock: "锁等待",
  connection: "连接压力",
  io: "I/O 压力",
  workload: "工作量变化",
  app_pool: "应用取连接受阻",
  app_threads: "应用请求线程压力",
  unknown: "未知症状",
};
const branchStatusLabels = {
  pending: "观察中",
  confirmed: "已确认",
  recovered: "已恢复",
  short_peak: "短峰未确认",
};
const evidenceCodeLabels = {
  sustained_execution_cpu: "持续执行 CPU",
  direct_execution_cpu: "直接执行 CPU",
  sustained_execution_cpu_match: "同一次持续执行 CPU 命中",
  sustained_execution_cpu_direct: "直接观察到持续执行 CPU",
  cpu_capacity_threshold: "达到可信容量阈值",
  cpu_near_core_backlog: "接近单核且存在运行积压",
  cpu_relative_growth: "相对健康基线显著增长",
  sustained_valid_health_60s: "连续 60 秒有效健康",
  template_new_work: "冷启动观察到新工作",
  template_relative_growth: "工作量相对健康基线增长",
  workload_growth_observed: "观察到工作量增长",
  workload_growth_after_existing_overload: "晚于既有过载出现",
  waiting_execution_excluded: "等待中的执行不归入 CPU",
  lock_wait_observed: "观察到行锁等待",
  row_lock_edges_observed: "观察到事务锁等待边",
  row_lock_blockers_ranked: "沿锁等待链还原阻塞事务",
  row_lock_wait_unresolved: "部分锁等待关系未解析",
  metadata_lock_candidates: "观察到元数据锁候选",
  connection_pressure_observed: "连接利用率达到压力阈值",
  connection_refusal_increased: "新增拒绝连接",
  connection_refusal_not_increased: "未见新增拒绝",
  connection_refusal_counter_observed: "已读取拒绝连接计数",
  threads_connected_observed: "已读取已连接数",
  threads_running_observed: "已读取运行线程数",
  max_connections_observed: "已读取连接上限",
  global_status_observed: "已读取全局状态",
  innodb_data_activity_observed: "观察到 InnoDB 数据读写活动",
  innodb_wait_pressure_observed: "观察到 InnoDB 等待压力",
  innodb_pending_io_observed: "观察到待完成 I/O",
  innodb_io_pressure_observed: "数据活动与等待同步异常",
  innodb_io_pressure_not_observed: "未见同步 I/O 压力",
  observed_current_workload: "观察到当前已完成工作量",
  observed_positive_increment: "观察到工作量正增量",
  positive_increment_share: "该指标正增量份额",
  observed_busy_thread_seconds: "繁忙线程命中秒数",
  new_work_in_window: "窗口内观察到新工作",
  observed_workload_with_truncated_baseline: "基线截断时观察到当前工作量",
  observed_positive_increment_with_incomplete_denominator: "分母不完整时观察到正增量",
  frequency_contribution_negative: "次数变化贡献为负",
  workload_growth_candidate: "工作量增长候选",
  stable_workload_observed: "工作量未见明显变化",
  average_duration_increased: "观察到平均耗时上升",
  average_duration_observed: "观察到平均耗时",
  earlier_pressure_source_observed: "观察到更早的压力来源",
  queue_evidence_observed: "观察到排队证据",
  suspected_affected_party_after_earlier_pressure_and_queue: "更早压力与排队证据下的疑似受影响方",
  workload_fell_with_resource_recovery: "工作量随资源恢复回落",
  candidate_and_cpu_windows_disjoint: "候选与 CPU 窗口不重叠",
  multiple_templates_common_co_movement: "多个模板共同涨落",
  multiple_templates_move_together: "多个模板共同涨落",
  indistinguishable_candidates: "候选不可区分",
  completion_frequency_positive_increment: "完成次数正增长",
  rows_examined_per_second_positive_increment: "每秒检查行数正增长",
  rows_sent_per_second_positive_increment: "每秒返回行数正增长",
  row_lock_current_waits_observed: "已读取当前行锁等待数",
  metadata_locks_observed: "已读取元数据锁",
  transactions_observed: "已读取事务快照",
  no_row_lock_wait_observed: "未见行锁等待",
  no_metadata_lock_pending_observed: "未见待处理元数据锁",
  connection_event_independent_of_cpu: "连接事件独立于 CPU",
  lock_event_independent_of_cpu: "锁事件独立于 CPU",
  current_completed_workload: "当前已完成工作量",
  only_duration_increased: "仅观察到耗时上升",
  temporal_order_overlap: "时间顺序重叠",
  prior_value_unavailable: "缺少前值",
  app_pool_pending_observed: "观察到等待取连接",
  app_pool_waiting_confirmed: "连续两次有效采样存在等待",
  app_pool_timeout_increased: "新增取连接超时",
  app_pool_borrowed_full: "连接池已借满（无等待）",
  app_pool_usage_duration_increased: "持有耗时上升（仅观察）",
  app_threads_busy_observed: "观察到业务请求线程繁忙",
  app_threads_pressure_confirmed: "连续两个有效窗口确认请求线程压力",
  app_http_latency_increased: "HTTP 平均耗时较健康基线显著上升",
  app_http_error_5xx_increased: "HTTP 5xx 比例较健康基线显著上升",
};
const missingLabels = {
  cpu_observation_missing: "缺少 CPU 观测",
  insufficient_cpu_samples: "CPU 样本不足，无法计算有效区间",
  boot_id_unavailable: "缺少主机启动标识",
  clock_ticks_unavailable: "缺少内核时钟节拍",
  target_process_unavailable: "目标进程不可见",
  sampling_gap: "采样存在空洞",
  monotonic_regression: "单调时钟回退",
  process_restarted: "进程重新启动",
  boot_generation_changed: "主机重新启动",
  process_counter_regression: "进程 CPU 计数回退",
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
  temporal_order_overlap: "时间顺序重叠",
  time_range_unavailable: "缺少有效时间范围",
  event_recovery_association_unavailable: "缺少恢复期关联证据",
  sql_workload_unavailable: "该事件没有冻结 SQL 工作量",
  source_server_generation_unavailable: "缺少数据库代次",
  source_consumer_status_unavailable: "缺少来源消费者状态",
  source_current_events_disabled: "当前语句消费者已关闭",
  source_current_events_permission_denied: "当前语句无权读取",
  source_current_events_timeout: "当前语句读取超时",
  source_current_events_unavailable: "当前语句不可用",
  source_history_events_disabled: "语句历史消费者已关闭",
  source_history_events_permission_denied: "语句历史无权读取",
  source_history_events_timeout: "语句历史读取超时",
  source_history_events_unavailable: "语句历史不可用",
  source_history_long_events_disabled: "长语句历史消费者已关闭",
  source_history_long_events_permission_denied: "长语句历史无权读取",
  source_history_long_events_timeout: "长语句历史读取超时",
  source_history_long_events_unavailable: "长语句历史不可用",
  source_sql_text_length_unavailable: "缺少 SQL 文本长度上限",
  source_history_capacity_unavailable: "缺少语句历史容量",
  source_history_long_capacity_unavailable: "缺少长语句历史容量",
  source_qcache_hits_unavailable: "缺少查询缓存命中计数",
  source_com_stmt_execute_unavailable: "缺少预处理执行计数",
  source_instrument_status_unavailable: "缺少语句仪表状态",
  source_statement_instruments_unavailable: "语句仪表不可用",
  source_thread_status_unavailable: "缺少线程状态",
  source_thread_instrumentation_unavailable: "线程仪表不完整",
  source_thread_history_unavailable: "线程历史不可用",
  application_pool_cause_unknown: "原因未知",
  application_disabled: "应用监控已关闭",
  application_timeout: "应用探测超时",
  application_permission_denied: "应用探测权限拒绝",
  application_response_too_large: "应用响应过大",
  application_redirect_blocked: "应用端点拒绝重定向",
  application_health_only: "应用仅开放健康检查",
  application_unavailable: "应用探测不可用",
  application_freshness_interrupted: "应用观测中断",
  application_freshness_stale: "应用观测过期",
  application_hikari_never_available: "连接池指标从未可用",
  application_hikari_missing: "连接池指标缺失",
  application_hikari_unavailable: "连接池指标不可用",
  application_metrics_incomplete: "连接池指标缺项",
  application_pool_mapping_ambiguous: "连接池映射不明确",
  application_pool_mapping_unmatched: "连接池未匹配",
  application_pool_missing: "绑定池缺失",
  application_generation_changed: "应用代次变化",
  application_binding_changed: "应用绑定变化",
  application_binding_mismatch: "目标库绑定不一致",
  application_counter_regressed: "应用计数回退",
  application_sampling_gap: "应用采样中断",
  application_monotonic_regression: "应用单调时钟回退",
  application_evidence_unavailable: "应用现场证据不可用",
  application_tomcat_scope_unknown: "业务连接器未确认",
  application_tomcat_metrics_missing: "Tomcat 线程指标缺项",
  application_tomcat_invalid_limit: "线程上限无效",
  application_tomcat_missing: "Tomcat 指标缺失",
  application_tomcat_unavailable: "Tomcat 指标不可用",
  application_tomcat_freshness_never_available: "Tomcat 从未可用",
  application_tomcat_freshness_stale: "Tomcat 指标过期",
  application_tomcat_freshness_interrupted: "Tomcat 采集中断",
  application_http_scope_unknown: "管理流量未排除",
  application_http_scope_changed: "HTTP 流量范围变化",
  application_http_window_unavailable: "尚无有效 HTTP 窗口",
  application_http_completed_unavailable: "HTTP 完成量缺失",
  application_http_insufficient_completions: "有效完成不足 20 次",
  application_http_latency_unavailable: "HTTP 总耗时缺失",
  application_http_error_rate_unavailable: "HTTP 5xx 缺失",
  application_http_missing: "HTTP 指标缺失",
  application_http_unavailable: "HTTP 指标不可用",
  application_http_freshness_never_available: "HTTP 从未可用",
  application_http_freshness_stale: "HTTP 指标过期",
  application_http_freshness_interrupted: "HTTP 采集中断",
  application_thread_latency_baseline_unavailable: "时延健康基线不足",
  application_thread_error_baseline_unavailable: "5xx 健康基线不足",
  application_thread_metrics_unavailable: "线程压力指标不足",
  application_thread_cause_unknown: "线程压力原因未知",
  global_status_unavailable: "全局状态不可用",
  global_status_permission_denied: "全局状态权限拒绝",
  global_status_timeout: "全局状态超时",
  innodb_transactions_unavailable: "事务表不可用",
  innodb_transactions_permission_denied: "事务表权限拒绝",
  innodb_transactions_timeout: "事务表超时",
  innodb_lock_waits_unavailable: "锁等待表不可用",
  innodb_lock_waits_permission_denied: "锁等待表权限拒绝",
  innodb_lock_waits_timeout: "锁等待表超时",
  processlist_unavailable: "进程列表不可用",
  processlist_permission_denied: "进程列表权限拒绝",
  processlist_timeout: "进程列表超时",
  metadata_locks_unavailable: "元数据锁表不可用",
  metadata_locks_permission_denied: "元数据锁表权限拒绝",
  metadata_locks_disabled: "元数据锁采集关闭",
  metadata_locks_timeout: "元数据锁表超时",
  innodb_row_lock_current_waits_unavailable: "缺少当前等待计数",
  connection_mapping_incomplete: "连接映射不完整",
  server_generation_unavailable: "数据库代次不可用",
  server_generation_changed: "数据库代次变化",
  connection_refusal_counter_regression: "连接计数回退",
  connection_refusal_counter_unavailable: "缺少拒绝连接计数",
  max_connections_unavailable: "缺少连接上限",
  threads_connected_unavailable: "缺少已连接数",
  threads_running_unavailable: "缺少运行线程数",
  innodb_io_unavailable: "I/O 指标不可用",
  innodb_io_permission_denied: "I/O 指标权限拒绝",
  innodb_io_timeout: "I/O 指标读取超时",
  innodb_io_comparison_unavailable: "缺少相邻有效基线，无法差分",
  innodb_io_evidence_incomplete: "I/O 证据不完整，不能确认或恢复",
  innodb_io_counter_regression: "I/O 计数回退",
  innodb_data_read_unavailable: "缺少数据读取字节数",
  innodb_data_reads_unavailable: "缺少数据读取操作数",
  innodb_data_written_unavailable: "缺少数据写入字节数",
  innodb_data_writes_unavailable: "缺少数据写入操作数",
  innodb_log_waits_unavailable: "缺少日志等待计数",
  innodb_log_write_requests_unavailable: "缺少日志写请求计数",
  innodb_log_writes_unavailable: "缺少日志写次数",
  innodb_buffer_pool_wait_free_unavailable: "缺少缓冲池等待空闲页计数",
  innodb_buffer_pool_read_requests_unavailable: "缺少缓冲池读请求计数",
  innodb_buffer_pool_reads_unavailable: "缺少缓冲池物理读计数",
  innodb_data_pending_reads_unavailable: "缺少待完成数据读计数",
  innodb_data_pending_writes_unavailable: "缺少待完成数据写计数",
  innodb_os_log_pending_fsyncs_unavailable: "缺少待完成日志 sync 计数",
  innodb_os_log_pending_writes_unavailable: "缺少待完成日志写计数",
  anomaly_recurred: "异常再次出现",
  health_unknown: "健康证据不足",
};
const workloadFlagLabels = {
  digest_time_gap: "摘要存在时间缺口",
  summary_capacity_reached: "摘要表达到容量上限",
  digest_overflow_observed: "观察到摘要溢出桶",
  digest_counter_regression: "摘要计数回退",
  counter_regression: "摘要计数回退",
  incomplete_snapshot: "摘要快照不完整",
  server_generation_changed: "数据库代次变化",
  baseline_rebuilt: "已重建基线",
  template_missing: "模板缺项",
  template_first_observed: "模板首次观察",
  sampling_gap: "采样存在空洞",
  monotonic_regression: "单调时钟回退",
  workload_denominator_incomplete: "工作量分母不完整",
  qcache_hits_increment: "查询缓存命中增长",
  prepared_statement_execute_increment: "预处理执行增长",
  digest_lost_increment: "摘要丢失计数增长",
};
const sourceFlagLabels = {
  source_incomplete_batch: "来源批次不完整",
  source_history_overlap_deduplicated: "已合并当前与历史重叠样本",
  source_history_ring_full: "语句历史缓冲已满",
  source_history_long_ring_full: "长语句历史缓冲已满",
  source_query_cache_hits_increment: "查询缓存命中增长，来源可能缺失",
  source_prepared_statement_executes_increment: "预处理执行增长，来源可能缺失",
  source_gap_clue_counter_regression: "来源缺口计数回退",
  source_server_generation_changed: "数据库代次变化",
  source_evidence_unavailable: "来源证据不可用",
  source_coverage_incomplete: "来源覆盖不完整",
  source_source_conflict: "来源证据冲突",
  source_template_conflict: "执行模板冲突",
  source_sql_text_missing: "缺少 SQL 文本",
  sampling_gap: "采样存在空洞",
  monotonic_regression: "单调时钟回退",
};
const sourceKindLabels = {
  http: "HTTP",
  task: "定时任务",
  unknown: "未知来源",
};
const sourceScopeLabels = {
  target_database: "目标库",
  other_database: "其他库",
  unknown: "未知范围",
};
const sourceReasonLabels = {
  no_source_comment: "无来源注释",
  non_header_comment: "非头部注释未采用",
  duplicate_source_comment: "重复或矛盾注释未采用",
  malformed_source_comment: "注释格式不安全",
  unsupported_source: "来源类型不支持",
  truncated_sql: "SQL 文本被截断",
  dynamic_route: "动态路径已降级",
  unsafe_source_value: "来源字段不安全",
  missing_sql_text: "缺少 SQL 文本",
  source_conflict: "来源证据冲突",
};
const sourceObservationStateLabels = {
  observed: "已观察来源样本",
  confirmed_zero_observations: "覆盖完整但未观察来源样本",
  coverage_incomplete: "来源覆盖不完整",
  evidence_unavailable: "来源证据不可用",
};
const streamLabels = {
  cpu: "CPU",
  attribution: "执行归属",
  digest: "摘要",
  source: "来源",
  signal: "信号",
  application: "应用",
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
  active: "已借连接",
  pending: "等待取连接",
  timeout_delta: "新增取连接超时",
  threads_connected: "已连接",
  threads_running: "运行中",
  max_connections: "连接上限",
  connection_utilization: "连接利用率",
  connection_refusal_total: "拒绝连接总数",
  connection_refusal_delta: "新增拒绝连接",
  innodb_data_read_delta: "数据读取字节增量",
  innodb_data_reads_delta: "数据读取操作增量",
  innodb_data_written_delta: "数据写入字节增量",
  innodb_data_writes_delta: "数据写入操作增量",
  innodb_log_waits_delta: "日志等待增量",
  innodb_log_write_requests_delta: "日志写请求增量",
  innodb_log_writes_delta: "日志写次数增量",
  innodb_buffer_pool_wait_free_delta: "缓冲池等待空闲页增量",
  innodb_buffer_pool_read_requests_delta: "缓冲池读请求增量",
  innodb_buffer_pool_reads_delta: "物理读增量",
  innodb_data_pending_reads: "待完成数据读",
  innodb_data_pending_writes: "待完成数据写",
  innodb_os_log_pending_fsyncs: "待完成日志 sync",
  innodb_os_log_pending_writes: "待完成日志写",
  usage_average_seconds: "持有平均耗时（秒）",
  acquire_average_seconds: "获取平均耗时（秒）",
  tomcat_busy_ratio: "业务线程占用率",
  http_latency_delta_seconds: "HTTP 平均耗时增量（秒）",
  http_error_5xx_rate_delta: "HTTP 5xx 比例增量",
  consecutive_valid_windows: "连续有效窗口",
  row_lock_waits: "行锁等待数",
};
const templateStatusLabels = {
  available: "安全模板",
  missing: "模板缺失",
  unsafe: "模板未保留",
  truncated: "模板已截断",
  not_applicable: "不适用",
};

function formatDateTime(value) {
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

function formatNumber(value, maximumFractionDigits = 2) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  return new Intl.NumberFormat("zh-CN", {
    maximumFractionDigits,
  }).format(Number(value));
}

function formatCores(value) {
  if (value === null || value === undefined) {
    return "未知";
  }
  return `${formatNumber(value, 2)} 核`;
}

function formatPercent(value) {
  if (value === null || value === undefined) {
    return "未知";
  }
  return `${formatNumber(Number(value) * 100, 1)}%`;
}

function formatInteger(value) {
  if (value === null || value === undefined) {
    return "未知";
  }
  return formatNumber(value, 0);
}

function symptomLabel(value) {
  return symptomLabels[value] || value || "未知症状";
}

function confidenceLabel(value) {
  return confidenceLabels[value] || value || "未知";
}

function roleLabel(value) {
  return roleLabels[value] || value || "未知";
}

function metricLabel(value) {
  return metricLabels[value] || value || "指标";
}

function templateLabel(template) {
  if (!template || typeof template !== "object") {
    return "未知模板";
  }
  if (template.template) {
    return template.template;
  }
  if (template.attribution_template_id) {
    return template.attribution_template_id;
  }
  if (template.digest) {
    return `摘要 ${template.digest}`;
  }
  return "未知模板";
}

function workloadTemplateLabel(template) {
  if (!template || typeof template !== "object") {
    return "模板未知";
  }
  if (template.template) {
    return template.template;
  }
  if (template.attribution_template_id) {
    return template.attribution_template_id;
  }
  if (template.digest) {
    return `mysql-digest:${template.digest}`;
  }
  return "模板未知";
}

function workloadDigestLabel(template) {
  if (!template?.digest) {
    return "";
  }
  return `mysql-digest:${template.digest}`;
}

function templateStatusLabel(status) {
  return templateStatusLabels[status] || status || "未知状态";
}

function workloadFlagLabel(code) {
  return (
    workloadFlagLabels[code] ||
    sourceFlagLabels[code] ||
    missingLabels[code] ||
    code ||
    "未知标记"
  );
}

function queueEvidenceLabel(status) {
  if (status === "observed") {
    return "排队证据已记录";
  }
  if (status === "missing") {
    return "排队证据缺失";
  }
  return "排队证据未记录";
}

function evidenceCodeLabel(code) {
  return (
    evidenceCodeLabels[code] ||
    missingLabels[code] ||
    sourceFlagLabels[code] ||
    workloadFlagLabels[code] ||
    code ||
    "证据"
  );
}

function missingLabel(code) {
  return (
    missingLabels[code] ||
    evidenceCodeLabels[code] ||
    sourceFlagLabels[code] ||
    workloadFlagLabels[code] ||
    code ||
    "未知缺项"
  );
}

function sourceKindLabel(value) {
  return sourceKindLabels[value] || value || "未知来源";
}

function sourceScopeLabel(value) {
  return sourceScopeLabels[value] || "未知范围";
}

function sourceReasonLabel(value) {
  return sourceReasonLabels[value] || value || "来源未知";
}

function sourceObservationStateLabel(value) {
  return (
    sourceObservationStateLabels[value] ||
    value ||
    "来源证据不可用"
  );
}

function sourceFlagLabel(code) {
  return sourceFlagLabels[code] || missingLabel(code);
}

function streamLabel(value) {
  return streamLabels[value] || value || "未知观测流";
}

function unknownGroupLabel(value) {
  if (value === "current_sustained_execution_cpu") {
    return "当前持续执行 CPU";
  }
  if (value === "new_work") {
    return "新增工作";
  }
  if (typeof value === "string" && value.startsWith("current_completed_workload:")) {
    return `当前完成工作量 · ${metricLabel(value.slice("current_completed_workload:".length))}`;
  }
  return value || "未知分组";
}

function branchStatusLabel(status) {
  return branchStatusLabels[status] || status || "未知";
}

function evidenceValue(item) {
  if (!item || item.value === null || item.value === undefined) {
    return "";
  }
  return formatNumber(item.value, 3);
}

function evidenceTemplate(item) {
  if (!item?.template) {
    return "";
  }
  return templateLabel(item.template);
}

function jointEvidenceText(item) {
  if (!item) {
    return "";
  }
  const parts = [];
  if (item.role === "inference") {
    parts.push("推断");
  } else if (item.role === "fact") {
    parts.push("事实");
  }
  parts.push(jointEvidenceLabel(item.code));
  if (item.side) {
    parts.push(jointSideLabel(item.side));
  }
  if (item.signal) {
    parts.push(jointSignalLabel(item.signal));
  }
  if (item.pool_alias) {
    parts.push(item.pool_alias);
  }
  if (item.metric) {
    parts.push(metricLabel(item.metric));
  }
  if (item.observed !== null && item.observed !== undefined) {
    parts.push(formatNumber(item.observed, 3));
  }
  if (item.at) {
    parts.push(formatDateTime(item.at));
  }
  return parts.join(" · ");
}

function formatDurationMS(value) {
  if (value === null || value === undefined) {
    return "未知";
  }
  const milliseconds = Number(value);
  if (!Number.isFinite(milliseconds)) {
    return "未知";
  }
  if (milliseconds >= 1000) {
    return `${formatNumber(milliseconds / 1000, 2)} s`;
  }
  return `${formatNumber(milliseconds, milliseconds < 1 ? 4 : 2)} ms`;
}

function formatMetricValue(metric, value) {
  if (value === null || value === undefined) {
    return "未知";
  }
  if (metric === "average_duration_ms") {
    return formatDurationMS(value);
  }
  const digits = metric.endsWith("_per_completion") ? 4 : 2;
  return formatNumber(value, digits);
}

function formatSignedMetricValue(metric, value) {
  if (value === null || value === undefined) {
    return "未知";
  }
  const formatted = formatMetricValue(metric, value);
  return Number(value) > 0 ? `+${formatted}` : formatted;
}

function workloadMetricValue(item, bucket, metric) {
  return item?.[bucket]?.[metric] ?? null;
}

function hasWorkloadMetric(bucket, metric) {
  return bucket?.[metric] !== null && bucket?.[metric] !== undefined;
}

function workloadItemKey(item, index) {
  return workloadRowKey(item, index);
}

function workloadSourceTemplate(item) {
  return sourceTemplateId(item?.template);
}

function workloadSourcePanel(item, index) {
  return sourcePanels[workloadItemKey(item, index)] || null;
}

function ensureWorkloadSourcePanel(item, index) {
  const key = workloadItemKey(item, index);
  if (!sourcePanels[key]) {
    sourcePanels[key] = createSourcePanel(
      defaultSourceScope(item?.template),
    );
  }
  return sourcePanels[key];
}

function clearWorkloadSourcePanels() {
  for (const key of Object.keys(sourcePanels)) {
    delete sourcePanels[key];
  }
}

function workloadSourceDiagnostics(data) {
  const flags = Array.isArray(data?.quality?.flags)
    ? data.quality.flags
    : [];
  const missing = [
    ...(Array.isArray(data?.missing) ? data.missing : []),
    ...(Array.isArray(data?.quality?.missing)
      ? data.quality.missing
      : []),
  ];
  return {
    flags: [...new Set(flags)],
    missing: [...new Set(missing)],
  };
}

function workloadWindowRange(window) {
  if (!window?.start_at || !window?.end_at) {
    return "未知窗口";
  }
  return `${formatDateTime(window.start_at)} 至 ${formatDateTime(window.end_at)}`;
}

function workloadEvidenceItemText(item) {
  if (!item) {
    return "";
  }
  const parts = [evidenceCodeLabel(item.code)];
  if (item.metric) {
    parts.push(metricLabel(item.metric));
  }
  if (item.value !== null && item.value !== undefined) {
    parts.push(
      item.metric === "average_duration_ms"
        ? formatDurationMS(item.value)
        : formatNumber(item.value, 4),
    );
  }
  if (item.window_id) {
    parts.push(`窗口 ${item.window_id}`);
  }
  return parts.join(" · ");
}

function workloadAssessmentValue(assessment) {
  if (!assessment) {
    return "";
  }
  const parts = [];
  if (assessment.metric) {
    parts.push(metricLabel(assessment.metric));
  }
  if (assessment.value !== null && assessment.value !== undefined) {
    parts.push(
      assessment.metric === "average_duration_ms"
        ? formatDurationMS(assessment.value)
        : formatNumber(assessment.value, 4),
    );
  }
  return parts.join(" · ");
}

function missingListText(values) {
  return (Array.isArray(values) ? values : []).map(missingLabel).join(" · ");
}

function workloadTemplateKey(item) {
  const identity = item?.template;
  const digest = String(identity?.digest || "").toLowerCase();
  if (/^[0-9a-f]{32}$/.test(digest)) {
    const scope = ["target_database", "other_database", "unknown"].includes(
      identity?.scope,
    )
      ? identity.scope
      : "unknown";
    const database = String(identity?.database || "");
    if (/^[A-Za-z0-9_-]{0,128}$/.test(database)) {
      return `${scope}|${database}|${digest}`;
    }
    return `mysql-digest:${digest}`;
  }
  return String(identity?.attribution_template_id || "");
}

function isWorkloadTemplateSelected(item) {
  const key = workloadTemplateKey(item);
  return Boolean(key) && navigationContext.value.template === key;
}

function selectWorkloadTemplate(item) {
  const key = workloadTemplateKey(item);
  if (!key) {
    return;
  }
  syncNavigation({
    template: navigationContext.value.template === key ? "" : key,
  });
}

function syncNavigation(patch) {
  const next = applyNavigationPatch(navigationContext.value, {
    ...patch,
    view: "diagnosis",
    event: props.eventId,
  });
  navigationContext.value = next;
  try {
    replaceHistoryUrl(buildNavigationUrl(next));
  } catch {
    // URL synchronization is optional for restricted browsers.
  }
}

async function loadWorkloadSources(item, index) {
  if (!confirmed.value) {
    return;
  }
  const template = workloadSourceTemplate(item);
  if (!template) {
    return;
  }
  const panel = ensureWorkloadSourcePanel(item, index);
  const requestId = ++panel.requestSequence;
  panel.loading = true;
  panel.error = "";
  try {
    const result = await getEventSources(
      props.eventId,
      eventSourceRequestParams(template, panel),
    );
    if (requestId !== panel.requestSequence) {
      return;
    }
    panel.data = result;
  } catch (error) {
    if (requestId !== panel.requestSequence) {
      return;
    }
    if (error.status === 401) {
      returnToLogin();
      return;
    }
    panel.error =
      error.status === 404
        ? "来源模板不可用或事件已变化"
        : "无法读取业务来源，请重试";
  } finally {
    if (requestId === panel.requestSequence) {
      panel.loading = false;
    }
  }
}

function toggleWorkloadSources(item, index) {
  if (!workloadSourceTemplate(item)) {
    return;
  }
  const panel = ensureWorkloadSourcePanel(item, index);
  panel.open = !panel.open;
  if (panel.open && !panel.data && !panel.loading) {
    void loadWorkloadSources(item, index);
  }
}

function retryWorkloadSources(item, index) {
  void loadWorkloadSources(item, index);
}

function applyWorkloadSourceSearch(item, index) {
  const panel = ensureWorkloadSourcePanel(item, index);
  panel.search = panel.searchDraft.trim();
  panel.page = 1;
  void loadWorkloadSources(item, index);
}

function clearWorkloadSourceSearch(item, index) {
  const panel = ensureWorkloadSourcePanel(item, index);
  panel.searchDraft = "";
  panel.search = "";
  panel.page = 1;
  void loadWorkloadSources(item, index);
}

function setWorkloadSourceSearchDraft(item, index, value) {
  ensureWorkloadSourcePanel(item, index).searchDraft = String(value || "");
}

function setWorkloadSourceScope(item, index, scope) {
  const panel = ensureWorkloadSourcePanel(item, index);
  panel.scope = normalizeSourceScope(scope);
  panel.page = 1;
  void loadWorkloadSources(item, index);
}

function changeWorkloadSourcePage(item, index, page) {
  const panel = ensureWorkloadSourcePanel(item, index);
  if (!Number.isInteger(page) || page < 1) {
    return;
  }
  const totalPages = panel.data?.total_pages || 0;
  if (page > 1 && totalPages > 0 && page > totalPages) {
    return;
  }
  panel.page = page;
  void loadWorkloadSources(item, index);
}

async function loadWorkload() {
  if (!confirmed.value) {
    workload.value = null;
    return;
  }
  const requestId = ++workloadRequestSequence;
  workloadLoading.value = true;
  workloadError.value = "";
  try {
    const result = await getEventSQL(props.eventId, {
      view: workloadView.value,
      search: workloadSearch.value,
      metric: workloadMetric.value,
      direction: workloadDirection.value,
      page: workloadPage.value,
      page_size: workloadPageSize,
      instance_id: navigationContext.value.instance || undefined,
    });
    if (requestId !== workloadRequestSequence) {
      return;
    }
    workload.value = result;
  } catch (error) {
    if (requestId !== workloadRequestSequence) {
      return;
    }
    if (error.status === 401) {
      returnToLogin();
      return;
    }
    const failure = classifyEventFailure(
      error,
      "无法读取 SQL 工作量",
    );
    if (error.status === 404) {
      notFound.value = true;
      detail.value = null;
      workload.value = null;
      return;
    }
    if ([403, 409, 410].includes(error.status)) {
      accessFailure.value = failure;
      detail.value = null;
      workload.value = null;
      return;
    }
    workloadError.value = failure.title;
  } finally {
    if (requestId === workloadRequestSequence) {
      workloadLoading.value = false;
    }
  }
}

function setWorkloadView(view) {
  if (workloadView.value === view) {
    return;
  }
  workloadView.value = view;
  workloadMetric.value = view === "new" ? "rank" : "completion_frequency";
  workloadDirection.value = view === "new" ? "asc" : "desc";
  workloadPage.value = 1;
  syncNavigation({ sqlView: view });
  void loadWorkload();
}

function applyWorkloadSearch() {
  workloadSearch.value = workloadSearchDraft.value.trim();
  workloadPage.value = 1;
  void loadWorkload();
}

function clearWorkloadSearch() {
  workloadSearchDraft.value = "";
  workloadSearch.value = "";
  workloadPage.value = 1;
  void loadWorkload();
}

function handleWorkloadMetricChange() {
  if (workloadMetric.value === "rank") {
    workloadDirection.value = "asc";
  }
  workloadPage.value = 1;
  void loadWorkload();
}

function toggleWorkloadDirection() {
  workloadDirection.value =
    workloadDirection.value === "desc" ? "asc" : "desc";
  workloadPage.value = 1;
  void loadWorkload();
}

function changeWorkloadPage(page) {
  if (page < 1) {
    return;
  }
  if (
    page > 1 &&
    workload.value?.total_pages &&
    page > workload.value.total_pages
  ) {
    return;
  }
  workloadPage.value = page;
  void loadWorkload();
}

function returnToLogin() {
  navigateToLogin(`${window.location.pathname}${window.location.search}`);
}

async function loadEvent() {
  loading.value = true;
  notFound.value = false;
  accessFailure.value = null;
  clearWorkloadSourcePanels();
  try {
    if (emptyState.value) {
      session.value = await getSession();
      detail.value = null;
      workload.value = null;
      return;
    }
    const [sessionDocument, eventDocumentValue] = await Promise.all([
      getSession(),
      getEvent(props.eventId),
    ]);
    session.value = sessionDocument;
    detail.value = eventDocumentValue;
    const recordFailure = resolveEventRecordFailure(
      eventDocumentValue,
      navigationContext.value.instance,
    );
    if (recordFailure) {
      accessFailure.value = recordFailure;
      detail.value = null;
      workload.value = null;
      return;
    }
    if (eventDocumentValue?.confirmed && eventDocumentValue?.event) {
      void loadWorkload();
    } else {
      workload.value = null;
    }
  } catch (error) {
    if (error.status === 401) {
      returnToLogin();
      return;
    }
    const failure = classifyEventFailure(error, "无法读取事件");
    if (failure.kind === "not_found") {
      notFound.value = true;
      detail.value = null;
      workload.value = null;
      return;
    }
    accessFailure.value = failure;
    detail.value = null;
    workload.value = null;
  } finally {
    loading.value = false;
  }
}

async function signOut() {
  logoutError.value = "";
  loggingOut.value = true;
  try {
    await logout();
    logoutToLogin();
  } catch (error) {
    if (error.status === 401) {
      logoutToLogin();
      return;
    }
    logoutError.value = "退出失败，请重试";
  } finally {
    loggingOut.value = false;
  }
}

onMounted(loadEvent);
</script>

<template>
  <div class="console-shell">
    <header class="topbar">
      <div class="topbar-inner">
        <div class="brand-lockup">
          <span class="brand-mark" aria-hidden="true">
            <Database :size="20" :stroke-width="2" />
          </span>
          <span class="brand-copy">
            <strong>MySQL 观测台</strong>
            <small>内部只读</small>
          </span>
        </div>

        <nav class="primary-nav" aria-label="工作区">
          <a class="nav-item nav-link" :href="overviewHref">
            <LayoutGrid :size="16" aria-hidden="true" />
            实例总览
          </a>
          <a
            class="nav-item nav-link is-active"
            aria-current="page"
            :href="diagnosisHref"
          >
            <Activity :size="16" aria-hidden="true" />
            异常诊断
          </a>
          <a
            class="nav-item nav-link"
            :href="replayHref"
          >
            <Rewind :size="16" aria-hidden="true" />
            现场回放
          </a>
        </nav>

        <div class="topbar-actions">
          <span class="readonly-badge">
            <ShieldCheck :size="15" aria-hidden="true" />
            内部只读
          </span>
          <span class="user-identity">
            <UserRound :size="15" aria-hidden="true" />
            {{ session?.username || "—" }}
          </span>
          <button
            class="ghost-button"
            type="button"
            :disabled="loggingOut"
            @click="signOut"
          >
            <LogOut :size="16" aria-hidden="true" />
            {{ loggingOut ? "正在退出" : "退出" }}
          </button>
        </div>
      </div>
    </header>

    <main class="event-page">
      <div class="event-toolbar">
        <a class="secondary-button button-link" :href="overviewHref">
          <ArrowLeft :size="16" aria-hidden="true" />
          返回实例总览
        </a>
        <div class="event-toolbar-actions">
          <button
            class="secondary-button"
            type="button"
            :disabled="loading"
            @click="loadEvent"
          >
            <RefreshCw :size="16" :class="{ spin: loading }" aria-hidden="true" />
            刷新
          </button>
          <a
            v-if="confirmed"
            class="primary-button button-link"
            :href="replayHref"
          >
            <Rewind :size="16" aria-hidden="true" />
            现场回放
          </a>
        </div>
      </div>

      <p v-if="logoutError" class="inline-error" role="alert">
        <CircleAlert :size="16" aria-hidden="true" />
        {{ logoutError }}
      </p>

      <section
        v-if="hasNavigationContext && !emptyState"
        class="navigation-context"
        aria-label="当前现场定位"
      >
        <div class="navigation-context-row">
          <span v-if="navigationContext.instance">
            实例 <code>{{ navigationContext.instance }}</code>
          </span>
          <span v-if="navigationContext.event">
            事件 <code>{{ navigationContext.event }}</code>
          </span>
          <span v-if="navigationContext.from || navigationContext.to">
            时间窗 <code>{{ contextTimeRange }}</code>
          </span>
          <span v-if="navigationContext.at">
            时刻
            <time :datetime="navigationContext.at">
              {{ formatDateTime(navigationContext.at) }}
            </time>
          </span>
          <span v-if="navigationContext.template">
            模板 <code>{{ navigationContext.template }}</code>
          </span>
          <span v-if="navigationContext.cursor">
            游标 <code>{{ navigationContext.cursor }}</code>
          </span>
        </div>
        <div class="navigation-context-actions">
          <a class="inline-action" :href="replayHref">
            <Rewind :size="14" aria-hidden="true" />
            现场回放
          </a>
        </div>
      </section>

      <section v-if="loading" class="loading-state" aria-live="polite">
        <RefreshCw class="spin" :size="20" aria-hidden="true" />
        正在读取事件
      </section>

      <section
        v-else-if="emptyState"
        class="error-state event-message-state"
        data-state="empty"
      >
        <History :size="24" aria-hidden="true" />
        <div>
          <h2>{{ emptyState.title }}</h2>
          <p>{{ emptyState.message }}</p>
          <a class="secondary-button button-link" :href="overviewHref">
            <ArrowLeft :size="16" aria-hidden="true" />
            返回实例总览
          </a>
        </div>
      </section>

      <section v-else-if="notFound" class="error-state event-message-state" role="alert">
        <CircleAlert :size="24" aria-hidden="true" />
        <div>
          <h2>未找到该事件</h2>
          <p>该事件编号不存在，或当前实例没有对应的观察记录。</p>
          <a class="secondary-button button-link" :href="overviewHref">
            <ArrowLeft :size="16" aria-hidden="true" />
            返回实例总览
          </a>
        </div>
      </section>

      <section
        v-else-if="accessFailure"
        class="error-state event-message-state"
        role="alert"
        :data-state="accessFailure.kind"
      >
        <CircleAlert :size="24" aria-hidden="true" />
        <div>
          <h2>{{ accessFailure.title }}</h2>
          <p>{{ accessFailure.message }}</p>
          <div class="error-actions">
            <button
              v-if="accessFailure.retry"
              class="secondary-button"
              type="button"
              @click="loadEvent"
            >
              <RefreshCw :size="16" aria-hidden="true" />
              重新读取
            </button>
            <a class="secondary-button button-link" :href="overviewHref">
              <ArrowLeft :size="16" aria-hidden="true" />
              返回实例总览
            </a>
          </div>
        </div>
      </section>

      <template v-else-if="detail">
        <header class="event-title-band">
          <div>
            <p class="section-label">
              <Activity :size="14" aria-hidden="true" />
              事件诊断
            </p>
            <div class="event-title-line">
              <h1>{{ headingTitle }}</h1>
              <span class="event-state" :class="stateClass">{{ stateLabel }}</span>
            </div>
            <p class="event-subline">
              <span>
                <Database :size="14" aria-hidden="true" />
                实例 <strong>{{ instanceID }}</strong>
              </span>
              <span v-if="confirmed">
                <FileText :size="14" aria-hidden="true" />
                事件编号 <code>{{ eventDocument.id }}</code>
              </span>
              <span v-else>
                <FileText :size="14" aria-hidden="true" />
                观察编号 <code>{{ observation?.id || eventId }}</code>
              </span>
            </p>
          </div>
          <div class="event-readonly-note">
            <ShieldCheck :size="16" aria-hidden="true" />
            只读诊断
          </div>
        </header>

        <template v-if="!confirmed">
          <section class="event-band unconfirmed-band" aria-labelledby="unconfirmed-title">
            <header class="band-heading">
              <div>
                <p class="section-label">OBSERVATION</p>
                <h2 id="unconfirmed-title">尚未确认</h2>
              </div>
              <span class="band-badge">未达到确认门槛</span>
            </header>
            <p class="band-copy">
              当前仅保留异常观察现场，尚未生成已确认事件或候选结论。
            </p>
            <LockChainPanel
              v-if="hasLockContext"
              :snapshot="lockSnapshot"
              :history="lockHistory"
              :branch="lockBranch"
            />
            <ConnectionIOPanel
              v-if="hasConnectionIOContext"
              :connection-snapshot="connectionSnapshot"
              :io-snapshot="ioSnapshot"
              :connection-history="connectionHistory"
              :io-history="ioHistory"
              :connection-branch="connectionBranch"
              :io-branch="ioBranch"
            />
            <div class="reading-grid">
              <article class="reading-panel">
                <header>
                  <span class="reading-kicker">当前值</span>
                  <strong>最新 CPU 观测</strong>
                </header>
                <dl class="reading-metrics">
                  <div>
                    <dt>mysqld 实际核数</dt>
                    <dd>{{ formatCores(currentCPU.mysql_cores) }}</dd>
                  </div>
                  <div>
                    <dt>可信容量</dt>
                    <dd>{{ formatCores(currentCPU.effective_cores) }}</dd>
                  </div>
                  <div>
                    <dt>逻辑核数</dt>
                    <dd>{{ formatInteger(currentCPU.logical_cpus) }}</dd>
                  </div>
                  <div>
                    <dt>最近观测</dt>
                    <dd>{{ formatDateTime(currentCPU.observed_at) }}</dd>
                  </div>
                </dl>
              </article>
              <article class="reading-panel">
                <header>
                  <span class="reading-kicker">现场窗口</span>
                  <strong>触发前后区间</strong>
                </header>
                <dl class="reading-metrics">
                  <div>
                    <dt>首次异常</dt>
                    <dd>{{ formatDateTime(observation?.triggered_at) }}</dd>
                  </div>
                  <div>
                    <dt>前窗开始</dt>
                    <dd>{{ formatDateTime(observation?.pre_window_start) }}</dd>
                  </div>
                  <div>
                    <dt>现场结束</dt>
                    <dd>{{ formatDateTime(observation?.post_window_end) }}</dd>
                  </div>
                  <div>
                    <dt>保留证据</dt>
                    <dd>{{ observation?.retained_evidence_ids?.length || 0 }} 项</dd>
                  </div>
                </dl>
              </article>
            </div>
            <div class="missing-panel">
              <h3>缺失与缺口</h3>
              <ul v-if="currentCPU.missing?.length || observation?.gaps?.length">
                <li v-for="item in currentCPU.missing || []" :key="`missing-${item}`">
                  {{ missingLabel(item) }}
                </li>
                <li v-for="gap in observation?.gaps || []" :key="`${gap.source}-${gap.start_at}-${gap.reason}`">
                  {{ gap.source }} · {{ missingLabel(gap.reason) }}
                </li>
              </ul>
              <p v-else>当前没有额外缺项记录。</p>
            </div>
            <ApplicationPoolPanel
              :application="displayedApplication"
              :history="applicationHistory"
            />
          </section>
        </template>

        <template v-else>
          <div
            class="event-priority-panels"
            :class="`primary-${primaryPanel}`"
          >
            <section
              v-if="primaryPanel === 'application'"
              class="event-band application-event-band"
              aria-label="应用连接池与请求线程"
            >
              <ApplicationPoolPanel
                :application="displayedApplication"
                :history="applicationHistory"
              />
            </section>

            <section
              v-if="hasConnectionIOContext"
              class="event-band connection-io-event-band"
              aria-label="数据库连接与 I/O 压力"
            >
              <ConnectionIOPanel
                :connection-snapshot="connectionSnapshot"
                :io-snapshot="ioSnapshot"
                :connection-history="connectionHistory"
                :io-history="ioHistory"
                :connection-branch="connectionBranch"
                :io-branch="ioBranch"
              />
            </section>

            <section
              class="event-band cpu-event-band"
              aria-labelledby="cpu-evidence-title"
            >
              <CpuEvidencePanel
                :focus="cpuFocus"
                :current="currentCPU"
                :history="historyCPU"
                :confirmed-at="eventDocument.confirmed_at"
              />
            </section>

            <section
              v-if="hasLockContext"
              class="event-band lock-event-band"
            >
              <LockChainPanel
                :snapshot="lockSnapshot"
                :history="lockHistory"
                :branch="lockBranch"
              />
            </section>
          </div>

          <section class="event-band" aria-labelledby="lifecycle-title">
            <header class="band-heading">
              <div>
                <p class="section-label">LIFECYCLE</p>
                <h2 id="lifecycle-title">事件时间</h2>
              </div>
              <span class="band-badge">{{ symptomLabel(eventDocument.symptom) }}</span>
            </header>
            <dl class="event-time-grid">
              <div>
                <dt>发生时间</dt>
                <dd>{{ formatDateTime(eventDocument.started_at) }}</dd>
              </div>
              <div>
                <dt>确认时间</dt>
                <dd>{{ formatDateTime(eventDocument.confirmed_at) }}</dd>
              </div>
              <div>
                <dt>恢复时间</dt>
                <dd>{{ eventDocument.recovered_at ? formatDateTime(eventDocument.recovered_at) : "尚未恢复" }}</dd>
              </div>
              <div>
                <dt>当前标记</dt>
                <dd>{{ eventDocument.state === "active" ? "当前事件" : "历史事件" }}</dd>
              </div>
            </dl>
          </section>

          <section
            v-if="joint"
            class="event-band joint-event-band"
            aria-labelledby="joint-title"
          >
            <header class="band-heading">
              <div>
                <p class="section-label">JOINT TIMELINE</p>
                <h2 id="joint-title">两侧先后</h2>
              </div>
              <span class="band-badge">Server 已计算</span>
            </header>

            <div class="joint-summary-grid">
              <article class="joint-conclusion-card">
                <div class="joint-conclusion-badges">
                  <span
                    class="confidence-badge"
                    :class="`confidence-${joint.confidence || 'unknown'}`"
                  >
                    置信度 {{ jointConfidenceLabel(joint.confidence) }}
                  </span>
                  <span class="joint-order-badge">
                    {{ jointOrderLabel(joint.order) }}
                  </span>
                </div>
                <h3>{{ jointConclusionLabel(joint.conclusion) }}</h3>
                <p v-if="joint.cause === 'unknown'">原因未知</p>
              </article>

              <dl class="joint-side-grid">
                <div
                  v-for="item in jointSideItems"
                  :key="item.key"
                  class="joint-side-card"
                >
                  <dt>{{ item.label }}</dt>
                  <dd>
                    <strong>{{ jointSideStateLabel(item.side.state) }}</strong>
                    <span v-if="item.side.reason">
                      {{ jointEvidenceLabel(item.side.reason) }}
                    </span>
                    <small v-if="item.side.branches?.length">
                      {{ item.side.branches.map(symptomLabel).join(" · ") }}
                    </small>
                  </dd>
                </div>
              </dl>
            </div>

            <div v-if="jointIntervals.length" class="joint-section">
              <h3>观测区间</h3>
              <ul class="joint-interval-list">
                <li
                  v-for="interval in jointIntervals"
                  :key="interval.id"
                >
                  <span
                    class="joint-side-pill"
                    :class="`joint-side-${interval.side}`"
                  >
                    {{ jointSideLabel(interval.side) }}
                  </span>
                  <strong>{{ jointSignalLabel(interval.signal) }}</strong>
                  <span>{{ jointIntervalKindLabel(interval.kind) }}</span>
                  <span v-if="interval.pool_alias">
                    {{ interval.pool_alias }}
                  </span>
                  <time>
                    {{ formatDateTime(interval.start_at) }} —
                    {{ formatDateTime(interval.end_at) }}
                  </time>
                  <span
                    v-if="!interval.known"
                    class="joint-unknown-pill"
                  >
                    未知
                  </span>
                  <small v-if="interval.reason">
                    {{ jointEvidenceLabel(interval.reason) }}
                  </small>
                </li>
              </ul>
            </div>

            <div class="joint-evidence-grid">
              <article class="joint-evidence-column">
                <header>
                  <h3>证据</h3>
                  <span>{{ jointEvidenceItems.length }}</span>
                </header>
                <ul v-if="jointEvidenceItems.length">
                  <li
                    v-for="(item, index) in jointEvidenceItems"
                    :key="`joint-evidence-${index}`"
                  >
                    {{ jointEvidenceText(item) }}
                  </li>
                </ul>
                <p v-else>无记录</p>
              </article>
              <article class="joint-evidence-column">
                <header>
                  <h3>反证</h3>
                  <span>{{ jointCounterevidence.length }}</span>
                </header>
                <ul v-if="jointCounterevidence.length">
                  <li
                    v-for="(item, index) in jointCounterevidence"
                    :key="`joint-counter-${index}`"
                  >
                    {{ jointEvidenceText(item) }}
                  </li>
                </ul>
                <p v-else>无记录</p>
              </article>
              <article class="joint-evidence-column">
                <header>
                  <h3>缺失</h3>
                  <span>{{ jointMissing.length }}</span>
                </header>
                <ul v-if="jointMissing.length">
                  <li
                    v-for="code in jointMissing"
                    :key="`joint-missing-${code}`"
                  >
                    {{ jointEvidenceLabel(code) }}
                  </li>
                </ul>
                <p v-else>无记录</p>
              </article>
            </div>
          </section>

          <section class="event-band workload-band" aria-labelledby="workload-title">
            <header class="band-heading">
              <div>
                <p class="section-label">SQL WORKLOAD</p>
                <h2 id="workload-title">SQL 工作量</h2>
              </div>
              <span class="band-badge">Server 计算与排序</span>
            </header>

            <div class="workload-controls">
              <div
                class="segmented-control"
                role="group"
                aria-label="SQL 工作量视角"
              >
                <button
                  class="segmented-option"
                  :class="{ 'is-active': workloadView === 'current' }"
                  type="button"
                  :aria-pressed="workloadView === 'current'"
                  :disabled="workloadLoading"
                  @click="setWorkloadView('current')"
                >
                  当前工作量
                </button>
                <button
                  class="segmented-option"
                  :class="{ 'is-active': workloadView === 'new' }"
                  type="button"
                  :aria-pressed="workloadView === 'new'"
                  :disabled="workloadLoading"
                  @click="setWorkloadView('new')"
                >
                  本次新增工作量
                </button>
              </div>

              <form class="workload-search" @submit.prevent="applyWorkloadSearch">
                <label class="workload-search-field">
                  <Search :size="15" aria-hidden="true" />
                  <input
                    v-model="workloadSearchDraft"
                    type="search"
                    placeholder="模板或表名"
                    aria-label="按安全模板或表名搜索"
                    maxlength="128"
                    :disabled="workloadLoading"
                  />
                </label>
                <button
                  class="workload-icon-button"
                  type="submit"
                  aria-label="搜索 SQL 工作量"
                  title="搜索"
                  :disabled="workloadLoading"
                >
                  <Search :size="16" aria-hidden="true" />
                </button>
                <button
                  v-if="workloadSearchDraft || workloadSearch"
                  class="workload-icon-button"
                  type="button"
                  aria-label="清除搜索"
                  title="清除搜索"
                  :disabled="workloadLoading"
                  @click="clearWorkloadSearch"
                >
                  <XCircle :size="16" aria-hidden="true" />
                </button>
              </form>

              <div class="workload-sort">
                <select
                  v-model="workloadMetric"
                  class="workload-select"
                  aria-label="工作量排序指标"
                  :disabled="workloadLoading"
                  @change="handleWorkloadMetricChange"
                >
                  <option
                    v-for="option in activeWorkloadMetricOptions"
                    :key="option.value"
                    :value="option.value"
                  >
                    {{ option.label }}
                  </option>
                </select>
                <button
                  class="workload-icon-button"
                  type="button"
                  :aria-label="workloadDirection === 'desc' ? '改为升序' : '改为降序'"
                  :title="workloadDirection === 'desc' ? '当前降序，改为升序' : '当前升序，改为降序'"
                  :disabled="workloadLoading"
                  @click="toggleWorkloadDirection"
                >
                  <ArrowUp
                    v-if="workloadDirection === 'asc'"
                    :size="16"
                    aria-hidden="true"
                  />
                  <ArrowDown v-else :size="16" aria-hidden="true" />
                </button>
              </div>
            </div>

            <div v-if="workloadError" class="workload-error" role="alert">
              <CircleAlert :size="17" aria-hidden="true" />
              <span>{{ workloadError }}</span>
              <button class="secondary-button" type="button" @click="loadWorkload">
                <RefreshCw :size="14" aria-hidden="true" />
                重试
              </button>
            </div>

            <section
              v-if="workloadLoading && !workload"
              class="loading-state workload-loading-state"
              aria-live="polite"
            >
              <RefreshCw class="spin" :size="20" aria-hidden="true" />
              正在读取 SQL 工作量
            </section>

            <template v-else-if="workload">
              <div class="workload-context">
                <div class="workload-context-row">
                  <span v-if="workload.window">
                    评估窗口 <code>{{ workload.window.id }}</code>
                    · {{ workloadWindowRange(workload.window) }}
                  </span>
                  <span v-if="workload.window && !workload.window.baseline_ready">
                    基线未就绪
                  </span>
                  <span>共 {{ workload.total }} 个模板</span>
                  <span v-if="workloadLoading" class="workload-updating">
                    <RefreshCw class="spin" :size="13" aria-hidden="true" />
                    正在更新
                  </span>
                </div>
                <div
                  v-if="workloadDiagnostics.flags.length || workloadDiagnostics.missing.length"
                  class="workload-quality-list"
                >
                  <span
                    v-for="flag in workloadDiagnostics.flags"
                    :key="`workload-flag-${flag}`"
                    class="workload-quality-chip"
                  >
                    {{ workloadFlagLabel(flag) }}
                  </span>
                  <span
                    v-for="item in workloadDiagnostics.missing"
                    :key="`workload-missing-${item}`"
                    class="workload-missing-chip"
                  >
                    {{ missingLabel(item) }}
                  </span>
                </div>
                <div
                  v-if="workload.zero_denominator_metrics?.length"
                  class="workload-quality-list"
                >
                  <span class="workload-quality-label">未计算增量份额</span>
                  <span
                    v-for="metric in workload.zero_denominator_metrics"
                    :key="`zero-denominator-${metric}`"
                    class="workload-quality-chip"
                  >
                    {{ metricLabel(metric) }}
                  </span>
                </div>
              </div>

              <div v-if="workloadItems.length" class="workload-list">
                <article
                  v-for="(item, index) in workloadItems"
                  :key="workloadItemKey(item, index)"
                  class="workload-row"
                  :class="{
                    'is-context-selected': isWorkloadTemplateSelected(item),
                  }"
                >
                  <header class="workload-row-header">
                    <div class="workload-template-block">
                      <code class="workload-template">{{ workloadTemplateLabel(item.template) }}</code>
                      <span
                        v-if="workloadDigestLabel(item.template)"
                        class="workload-template-id"
                      >
                        {{ workloadDigestLabel(item.template) }}
                      </span>
                    </div>
                    <div class="workload-row-badges">
                      <span
                        v-if="item.template.template_status && item.template.template_status !== 'available'"
                        class="template-status-badge"
                      >
                        {{ templateStatusLabel(item.template.template_status) }}
                      </span>
                      <span
                        v-if="item.evidence_level"
                        class="confidence-badge"
                        :class="`confidence-${item.evidence_level || 'unknown'}`"
                      >
                        证据 {{ confidenceLabel(item.evidence_level) }}
                      </span>
                      <span v-if="item.rank" class="workload-rank-badge">
                        诊断排名 {{ item.rank }}
                      </span>
                      <span v-if="item.tied" class="workload-rank-badge">
                        并列 {{ item.tie_size }}
                      </span>
                      <span
                        v-if="item.crosses_top_three_boundary"
                        class="workload-rank-badge"
                      >
                        跨前三边界
                      </span>
                      <button
                        v-if="workloadTemplateKey(item)"
                        class="template-pin-button"
                        :class="{
                          'is-selected': isWorkloadTemplateSelected(item),
                        }"
                        type="button"
                        :aria-pressed="isWorkloadTemplateSelected(item)"
                        :aria-label="
                          isWorkloadTemplateSelected(item)
                            ? '取消固定此模板'
                            : '固定此模板到当前地址'
                        "
                        :title="
                          isWorkloadTemplateSelected(item)
                            ? '取消固定此模板'
                            : '固定此模板'
                        "
                        @click="selectWorkloadTemplate(item)"
                      >
                        <Pin :size="13" aria-hidden="true" />
                        {{
                          isWorkloadTemplateSelected(item)
                            ? "已固定"
                            : "固定模板"
                        }}
                      </button>
                    </div>
                  </header>

                  <div class="workload-row-meta">
                    <span
                      v-for="(assessment, assessmentIndex) in item.assessments || []"
                      :key="`workload-role-${index}-${assessmentIndex}`"
                      class="workload-role-badge"
                      :class="`confidence-${assessment.confidence || 'unknown'}`"
                    >
                      {{ roleLabel(assessment.role) }} · 置信度
                      {{ confidenceLabel(assessment.confidence) }}
                    </span>
                    <span
                      v-if="!(item.assessments && item.assessments.length)"
                      class="workload-unknown-badge"
                    >
                      角色未判定
                    </span>
                    <span
                      class="workload-queue-badge"
                      :class="`queue-${item.queue_evidence?.status || 'not_recorded'}`"
                    >
                      {{ queueEvidenceLabel(item.queue_evidence?.status) }}
                    </span>
                    <span v-if="item.first_anomaly_window" class="workload-meta-item">
                      首次异常窗口 #{{ item.first_anomaly_window.sequence }} ·
                      {{ formatDateTime(item.first_anomaly_window.end_at) }}
                    </span>
                    <button
                      v-if="workloadSourceTemplate(item)"
                      class="workload-source-toggle"
                      :class="{
                        'is-open': workloadSourcePanel(item, index)?.open,
                      }"
                      type="button"
                      :aria-expanded="workloadSourcePanel(item, index)?.open ? 'true' : 'false'"
                      @click="toggleWorkloadSources(item, index)"
                    >
                      <ChevronUp
                        v-if="workloadSourcePanel(item, index)?.open"
                        :size="15"
                        aria-hidden="true"
                      />
                      <ChevronDown v-else :size="15" aria-hidden="true" />
                      <span>业务来源</span>
                      <span
                        v-if="item.source"
                        class="workload-source-count"
                        title="观察样本仅表示直接观察到的执行，不代表调用总量或每次请求 SQL 数"
                      >
                        观察样本 {{ item.source.observed_samples }}
                      </span>
                    </button>
                    <span
                      v-else-if="item.source"
                      class="workload-meta-item"
                      title="观察样本仅表示直接观察到的执行，不代表调用总量或每次请求 SQL 数"
                    >
                      观察样本 {{ item.source.observed_samples }}
                    </span>
                    <span class="workload-meta-item">
                      事实 {{ item.evidence?.facts?.length || 0 }} · 推断
                      {{ item.evidence?.inferences?.length || 0 }} · 反证
                      {{ item.evidence?.counterevidence?.length || 0 }} · 未知/缺失
                      {{ item.missing?.length || 0 }}
                    </span>
                  </div>

                  <section
                    v-if="workloadSourcePanel(item, index)?.open"
                    class="workload-source-panel"
                    aria-label="业务来源"
                  >
                    <header class="workload-source-panel-header">
                      <div class="workload-source-panel-title">
                        <strong>业务来源</strong>
                        <span v-if="workloadSourcePanel(item, index)?.data">
                          {{
                            sourceObservationStateLabel(
                              workloadSourcePanel(item, index).data
                                .observation_state,
                            )
                          }}
                        </span>
                      </div>
                      <span
                        v-if="workloadSourcePanel(item, index)?.loading"
                        class="workload-updating"
                      >
                        <RefreshCw
                          class="spin"
                          :size="13"
                          aria-hidden="true"
                        />
                        正在更新
                      </span>
                    </header>

                    <form
                      class="workload-source-controls"
                      @submit.prevent="applyWorkloadSourceSearch(item, index)"
                    >
                      <label class="workload-source-search-field">
                        <Search :size="14" aria-hidden="true" />
                        <input
                          :value="workloadSourcePanel(item, index)?.searchDraft || ''"
                          type="search"
                          placeholder="方法、路由、任务或应用"
                          aria-label="搜索业务来源"
                          maxlength="128"
                          :disabled="workloadSourcePanel(item, index)?.loading"
                          @input="setWorkloadSourceSearchDraft(item, index, $event.target.value)"
                        />
                      </label>
                      <button
                        class="workload-icon-button"
                        type="submit"
                        aria-label="搜索业务来源"
                        title="搜索"
                        :disabled="workloadSourcePanel(item, index)?.loading"
                      >
                        <Search :size="15" aria-hidden="true" />
                      </button>
                      <button
                        v-if="
                          workloadSourcePanel(item, index)?.searchDraft ||
                          workloadSourcePanel(item, index)?.search
                        "
                        class="workload-icon-button"
                        type="button"
                        aria-label="清除来源搜索"
                        title="清除搜索"
                        :disabled="workloadSourcePanel(item, index)?.loading"
                        @click="clearWorkloadSourceSearch(item, index)"
                      >
                        <XCircle :size="15" aria-hidden="true" />
                      </button>
                      <select
                        class="workload-select workload-source-scope"
                        aria-label="来源范围"
                        :value="workloadSourcePanel(item, index)?.scope || ''"
                        :disabled="workloadSourcePanel(item, index)?.loading"
                        @change="setWorkloadSourceScope(item, index, $event.target.value)"
                      >
                        <option
                          v-for="option in EVENT_SOURCE_SCOPE_OPTIONS"
                          :key="`source-scope-${option.value}`"
                          :value="option.value"
                        >
                          {{ option.label }}
                        </option>
                      </select>
                    </form>

                    <div
                      v-if="workloadSourcePanel(item, index)?.error"
                      class="workload-error workload-source-error"
                      role="alert"
                    >
                      <CircleAlert :size="16" aria-hidden="true" />
                      <span>{{ workloadSourcePanel(item, index).error }}</span>
                      <button
                        class="secondary-button"
                        type="button"
                        @click="retryWorkloadSources(item, index)"
                      >
                        <RefreshCw :size="14" aria-hidden="true" />
                        重试
                      </button>
                    </div>

                    <div
                      v-if="
                        workloadSourcePanel(item, index)?.loading &&
                        !workloadSourcePanel(item, index)?.data
                      "
                      class="workload-source-state"
                    >
                      <RefreshCw
                        class="spin"
                        :size="18"
                        aria-hidden="true"
                      />
                      <span>正在读取业务来源</span>
                    </div>

                    <template
                      v-else-if="workloadSourcePanel(item, index)?.data"
                    >
                      <div
                        v-if="
                          workloadSourceDiagnostics(
                            workloadSourcePanel(item, index).data,
                          ).flags.length ||
                          workloadSourceDiagnostics(
                            workloadSourcePanel(item, index).data,
                          ).missing.length
                        "
                        class="workload-quality-list workload-source-quality"
                      >
                        <span
                          v-for="flag in workloadSourceDiagnostics(
                            workloadSourcePanel(item, index).data,
                          ).flags"
                          :key="`source-flag-${index}-${flag}`"
                          class="workload-quality-chip"
                        >
                          {{ sourceFlagLabel(flag) }}
                        </span>
                        <span
                          v-for="code in workloadSourceDiagnostics(
                            workloadSourcePanel(item, index).data,
                          ).missing"
                          :key="`source-missing-${index}-${code}`"
                          class="workload-missing-chip"
                        >
                          {{ missingLabel(code) }}
                        </span>
                      </div>

                      <div
                        v-if="workloadSourcePanel(item, index).data.items?.length"
                        class="workload-source-list"
                      >
                        <article
                          v-for="(source, sourceIndex) in workloadSourcePanel(item, index).data.items"
                          :key="`workload-source-${index}-${sourceIndex}`"
                          class="workload-source-entry"
                        >
                          <header class="workload-source-entry-header">
                            <span class="workload-source-kind">
                              {{ sourceKindLabel(source.kind) }}
                            </span>
                            <span
                              class="workload-source-scope"
                              :class="`scope-${source.scope}`"
                            >
                              {{ sourceScopeLabel(source.scope) }}
                            </span>
                            <span
                              v-if="
                                source.kind !== 'unknown' &&
                                source.apps?.length
                              "
                              class="workload-source-app"
                            >
                              {{ source.apps.join("、") }}
                            </span>
                            <span
                              class="workload-source-observed"
                              title="观察样本仅表示直接观察到的执行，不代表调用总量或每次请求 SQL 数"
                            >
                              观察样本 {{ source.observed_samples }}
                            </span>
                          </header>
                          <div class="workload-source-entry-body">
                            <template v-if="source.kind === 'http'">
                              <code
                                v-if="source.method"
                                class="workload-source-method"
                              >
                                {{ source.method }}
                              </code>
                              <code
                                v-if="source.route"
                                class="workload-source-route"
                              >
                                {{ source.route }}
                              </code>
                            </template>
                            <template v-else-if="source.kind === 'task'">
                              <code v-if="source.task">
                                {{ source.task }}
                              </code>
                              <span v-else>任务名未知</span>
                            </template>
                            <ul
                              v-else-if="source.unknown_reasons?.length"
                              class="workload-source-unknown-reasons"
                            >
                              <li
                                v-for="(reason, reasonIndex) in source.unknown_reasons"
                                :key="`source-reason-${index}-${sourceIndex}-${reasonIndex}`"
                              >
                                {{ sourceReasonLabel(reason.reason) }} ·
                                {{ reason.observed_samples }} 个样本
                              </li>
                            </ul>
                            <span v-else class="workload-source-unknown">
                              来源未知
                            </span>
                          </div>
                        </article>
                      </div>

                      <div
                        v-else-if="!workloadSourcePanel(item, index).loading"
                        class="workload-source-state"
                      >
                        <Search :size="18" aria-hidden="true" />
                        <strong>
                          {{
                            workloadSourcePanel(item, index).search ||
                            workloadSourcePanel(item, index).scope
                              ? "当前筛选范围内没有来源样本"
                              : sourceObservationStateLabel(
                                  workloadSourcePanel(item, index).data
                                    .observation_state,
                                )
                          }}
                        </strong>
                      </div>

                      <p class="workload-source-note">
                        观察样本仅表示直接观察到的执行，不代表接口调用总量或每次请求的 SQL 数。
                      </p>

                      <footer
                        v-if="workloadSourcePanel(item, index).data.total > 0"
                        class="workload-source-pagination"
                      >
                        <span>
                          共 {{ workloadSourcePanel(item, index).data.total }} 个来源条目 ·
                          第 {{ workloadSourcePanel(item, index).data.page }} /
                          {{ workloadSourcePanel(item, index).data.total_pages }} 页
                        </span>
                        <div class="workload-pagination-buttons">
                          <button
                            class="workload-icon-button"
                            type="button"
                            aria-label="上一页来源"
                            title="上一页"
                            :disabled="
                              !workloadSourcePanel(item, index).data
                                .has_previous ||
                              workloadSourcePanel(item, index).loading
                            "
                            @click="
                              changeWorkloadSourcePage(
                                item,
                                index,
                                workloadSourcePanel(item, index).data.page - 1,
                              )
                            "
                          >
                            <ChevronLeft :size="16" aria-hidden="true" />
                          </button>
                          <button
                            class="workload-icon-button"
                            type="button"
                            aria-label="下一页来源"
                            title="下一页"
                            :disabled="
                              !workloadSourcePanel(item, index).data.has_next ||
                              workloadSourcePanel(item, index).loading
                            "
                            @click="
                              changeWorkloadSourcePage(
                                item,
                                index,
                                workloadSourcePanel(item, index).data.page + 1,
                              )
                            "
                          >
                            <ChevronRight :size="16" aria-hidden="true" />
                          </button>
                        </div>
                      </footer>
                    </template>
                  </section>

                  <div class="workload-metrics-grid workload-primary-grid">
                    <div
                      v-for="metric in workloadPrimaryMetrics"
                      :key="`primary-${metric.key}`"
                      class="workload-metric"
                    >
                      <span class="workload-metric-label">{{ metric.label }}</span>
                      <div class="workload-metric-values">
                        <span>
                          <em>基线</em>
                          <strong>
                            {{ formatMetricValue(metric.key, workloadMetricValue(item, "baseline", metric.key)) }}
                          </strong>
                        </span>
                        <span>
                          <em>当前</em>
                          <strong>
                            {{ formatMetricValue(metric.key, workloadMetricValue(item, "current", metric.key)) }}
                          </strong>
                        </span>
                        <span
                          v-if="hasWorkloadMetric(item.positive_increment, metric.key)"
                          class="positive-value"
                        >
                          <em>新增</em>
                          <strong>
                            {{ formatSignedMetricValue(metric.key, workloadMetricValue(item, "positive_increment", metric.key)) }}
                          </strong>
                        </span>
                      </div>
                    </div>
                  </div>

                  <div
                    v-if="item.rows_examined_decomposition"
                    class="workload-decomposition"
                  >
                    <span class="workload-decomposition-title">检查行数精确拆分</span>
                    <span>
                      总变化
                      {{ formatSignedMetricValue("rows_examined_per_second", item.rows_examined_decomposition.total_delta_per_second) }}
                    </span>
                    <span>
                      次数变化贡献
                      {{ formatSignedMetricValue("rows_examined_per_second", item.rows_examined_decomposition.frequency_contribution_per_second) }}
                    </span>
                    <span>
                      每次工作变化贡献
                      {{ formatSignedMetricValue("rows_examined_per_second", item.rows_examined_decomposition.per_completion_contribution_per_second) }}
                    </span>
                  </div>

                  <details class="workload-details">
                    <summary>展开维度、证据与角色</summary>
                    <div class="workload-details-body">
                      <section class="workload-detail-section">
                        <h3>其他工作量维度</h3>
                        <div class="workload-metrics-grid workload-secondary-grid">
                          <div
                            v-for="metric in workloadSecondaryMetrics"
                            :key="`secondary-${metric.key}`"
                            class="workload-metric"
                          >
                            <span class="workload-metric-label">{{ metric.label }}</span>
                            <div class="workload-metric-values">
                              <span>
                                <em>基线</em>
                                <strong>
                                  {{ formatMetricValue(metric.key, workloadMetricValue(item, "baseline", metric.key)) }}
                                </strong>
                              </span>
                              <span>
                                <em>当前</em>
                                <strong>
                                  {{ formatMetricValue(metric.key, workloadMetricValue(item, "current", metric.key)) }}
                                </strong>
                              </span>
                              <span
                                v-if="hasWorkloadMetric(item.positive_increment, metric.key)"
                                class="positive-value"
                              >
                                <em>新增</em>
                                <strong>
                                  {{ formatSignedMetricValue(metric.key, workloadMetricValue(item, "positive_increment", metric.key)) }}
                                </strong>
                              </span>
                            </div>
                          </div>
                        </div>
                      </section>

                      <section class="workload-detail-section">
                        <h3>角色与置信度</h3>
                        <ul
                          v-if="item.assessments?.length"
                          class="workload-assessment-list"
                        >
                          <li
                            v-for="(assessment, assessmentIndex) in item.assessments"
                            :key="`assessment-${index}-${assessmentIndex}`"
                          >
                            <strong>
                              {{ roleLabel(assessment.role) }} · 置信度
                              {{ confidenceLabel(assessment.confidence) }}
                            </strong>
                            <span v-if="workloadAssessmentValue(assessment)">
                              {{ workloadAssessmentValue(assessment) }}
                            </span>
                            <code v-if="assessment.reason_codes?.length">
                              {{ assessment.reason_codes.map(evidenceCodeLabel).join(" · ") }}
                            </code>
                          </li>
                        </ul>
                        <p v-else class="workload-detail-empty">未知</p>
                      </section>

                      <section class="workload-detail-section">
                        <h3>繁忙线程与排队证据</h3>
                        <div class="workload-detail-facts">
                          <p>
                            <strong>繁忙线程</strong>
                            <span
                              v-if="item.busy_thread_seconds !== null && item.busy_thread_seconds !== undefined"
                            >
                              命中 {{ item.busy_thread_seconds }} 秒
                              <template v-if="item.busy_thread_support">
                                · 可辨认格
                                {{ item.busy_thread_support.recognizable_statement_cells }}/{{ item.busy_thread_support.total_busy_mixed_cells }}
                                · 冷线程命中
                                {{ item.busy_thread_support.cold_hit_cells }}
                              </template>
                            </span>
                            <span v-else>未知</span>
                          </p>
                          <p>
                            <strong>排队证据</strong>
                            <span>{{ queueEvidenceLabel(item.queue_evidence?.status) }}</span>
                            <span v-if="item.queue_evidence?.missing?.length">
                              · {{ missingListText(item.queue_evidence.missing) }}
                            </span>
                          </p>
                          <p v-if="item.first_anomaly_window">
                            <strong>首次异常窗口</strong>
                            <span>
                              #{{ item.first_anomaly_window.sequence }} ·
                              {{ item.first_anomaly_window.id }} ·
                              {{ formatDateTime(item.first_anomaly_window.end_at) }}
                            </span>
                          </p>
                        </div>
                        <ul
                          v-if="item.queue_evidence?.evidence?.length"
                          class="workload-evidence-items"
                        >
                          <li
                            v-for="(evidenceItem, evidenceIndex) in item.queue_evidence.evidence"
                            :key="`queue-${index}-${evidenceIndex}`"
                          >
                            {{ workloadEvidenceItemText(evidenceItem) }}
                          </li>
                        </ul>
                      </section>

                      <section class="workload-detail-section">
                        <h3>四类证据</h3>
                        <div class="workload-evidence-grid">
                          <div class="workload-evidence-group">
                            <h4>
                              事实
                              <span>{{ item.evidence?.facts?.length || 0 }}</span>
                            </h4>
                            <ul v-if="item.evidence?.facts?.length">
                              <li
                                v-for="(evidenceItem, evidenceIndex) in item.evidence.facts"
                                :key="`fact-${index}-${evidenceIndex}`"
                              >
                                {{ workloadEvidenceItemText(evidenceItem) }}
                              </li>
                            </ul>
                            <p v-else>无记录</p>
                          </div>
                          <div class="workload-evidence-group">
                            <h4>
                              推断
                              <span>{{ item.evidence?.inferences?.length || 0 }}</span>
                            </h4>
                            <ul v-if="item.evidence?.inferences?.length">
                              <li
                                v-for="(evidenceItem, evidenceIndex) in item.evidence.inferences"
                                :key="`inference-${index}-${evidenceIndex}`"
                              >
                                {{ workloadEvidenceItemText(evidenceItem) }}
                              </li>
                            </ul>
                            <p v-else>无记录</p>
                          </div>
                          <div class="workload-evidence-group">
                            <h4>
                              反证
                              <span>{{ item.evidence?.counterevidence?.length || 0 }}</span>
                            </h4>
                            <ul v-if="item.evidence?.counterevidence?.length">
                              <li
                                v-for="(evidenceItem, evidenceIndex) in item.evidence.counterevidence"
                                :key="`counter-${index}-${evidenceIndex}`"
                              >
                                {{ workloadEvidenceItemText(evidenceItem) }}
                              </li>
                            </ul>
                            <p v-else>无记录</p>
                          </div>
                          <div class="workload-evidence-group">
                            <h4>
                              未知/缺失
                              <span>{{ item.missing?.length || 0 }}</span>
                            </h4>
                            <ul v-if="item.missing?.length">
                              <li
                                v-for="missingCode in item.missing"
                                :key="`item-missing-${index}-${missingCode}`"
                              >
                                {{ missingLabel(missingCode) }}
                              </li>
                            </ul>
                            <p v-else>无记录</p>
                          </div>
                        </div>
                      </section>
                    </div>
                  </details>
                </article>
              </div>

              <div v-else-if="!workloadLoading" class="workload-empty">
                <Search :size="22" aria-hidden="true" />
                <strong>
                  {{ workloadUnavailable ? "SQL 工作量不可用" : "没有符合条件的 SQL 模板" }}
                </strong>
                <p v-if="workloadUnavailable">
                  该事件没有冻结的 SQL 工作量证据。
                </p>
                <p v-else>
                  当前视角、搜索和分页范围内没有结果。
                </p>
              </div>

              <div
                v-if="workload.total > 0"
                class="workload-pagination"
              >
                <span>
                  共 {{ workload.total }} 个模板 · 第 {{ workload.page }} /
                  {{ workload.total_pages }} 页
                </span>
                <div class="workload-pagination-buttons">
                  <button
                    class="workload-icon-button"
                    type="button"
                    aria-label="上一页"
                    title="上一页"
                    :disabled="!workload.has_previous || workloadLoading"
                    @click="changeWorkloadPage(workload.page - 1)"
                  >
                    <ChevronLeft :size="17" aria-hidden="true" />
                  </button>
                  <button
                    class="workload-icon-button"
                    type="button"
                    aria-label="下一页"
                    title="下一页"
                    :disabled="!workload.has_next || workloadLoading"
                    @click="changeWorkloadPage(workload.page + 1)"
                  >
                    <ChevronRight :size="17" aria-hidden="true" />
                  </button>
                </div>
              </div>
            </template>
          </section>

          <section
            v-if="primaryPanel !== 'application'"
            class="event-band application-event-band"
          >
            <ApplicationPoolPanel
              :application="displayedApplication"
              :history="applicationHistory"
            />
          </section>

          <section class="event-band" aria-labelledby="candidates-title">
            <header class="band-heading">
              <div>
                <p class="section-label">CANDIDATES</p>
                <h2 id="candidates-title">候选</h2>
              </div>
              <span class="band-badge">Server 已计算</span>
            </header>
            <div
              v-if="roleGroups.length > 0 || unknowns.rankingCandidates.length > 0"
              class="candidate-groups"
            >
              <section
                v-for="group in roleGroups"
                :key="group.key"
                class="candidate-group"
              >
                <header>
                  <h3>{{ group.label }}</h3>
                  <span>{{ group.items.length }} 项</span>
                </header>
                <ul class="candidate-list">
                  <li
                    v-for="(candidate, index) in group.items"
                    :key="`${group.key}-${candidate.id || index}`"
                  >
                    <div class="candidate-top">
                      <strong>{{ templateLabel(candidate.template) }}</strong>
                      <span
                        class="confidence-badge"
                        :class="`confidence-${candidate.confidence || 'unknown'}`"
                      >
                        置信度 {{ confidenceLabel(candidate.confidence) }}
                      </span>
                    </div>
                    <div class="candidate-meta">
                      <span>角色 {{ roleLabel(candidate.role) }}</span>
                      <span v-if="candidate.rank">排名 {{ candidate.rank }}</span>
                      <span v-if="candidate.metric">{{ metricLabel(candidate.metric) }}</span>
                      <span v-if="candidate.value !== null && candidate.value !== undefined">
                        {{ formatNumber(candidate.value, 3) }}
                      </span>
                    </div>
                    <p
                      v-if="candidate.reason_codes?.length"
                      class="candidate-reasons"
                    >
                      {{ candidate.reason_codes.map(evidenceCodeLabel).join(" · ") }}
                    </p>
                  </li>
                </ul>
              </section>
              <section
                v-if="unknowns.rankingCandidates.length > 0"
                class="candidate-group"
              >
                <header>
                  <h3>未知排序候选</h3>
                  <span>{{ unknowns.rankingCandidates.length }} 项</span>
                </header>
                <ul class="candidate-list">
                  <li
                    v-for="(item, index) in unknowns.rankingCandidates"
                    :key="`unknown-ranking-${index}`"
                  >
                    <div class="candidate-top">
                      <strong>{{ templateLabel(item.candidate?.template) }}</strong>
                      <span class="confidence-badge confidence-unknown">
                        证据 未知
                      </span>
                    </div>
                    <div class="candidate-meta">
                      <span>{{ unknownGroupLabel(item.group) }}</span>
                      <span v-if="item.metric">{{ metricLabel(item.metric) }}</span>
                      <span
                        v-if="
                          item.candidate?.current_value !== null &&
                          item.candidate?.current_value !== undefined
                        "
                      >
                        当前 {{ formatNumber(item.candidate.current_value, 3) }}
                      </span>
                    </div>
                    <p
                      v-if="item.candidate?.reason_codes?.length"
                      class="candidate-reasons"
                    >
                      {{ item.candidate.reason_codes.map(evidenceCodeLabel).join(" · ") }}
                    </p>
                  </li>
                </ul>
              </section>
            </div>
            <div v-else class="unknown-state">
              <HelpCircle :size="22" aria-hidden="true" />
              <div>
                <strong>候选未知</strong>
                <p>当前证据不足以给出可区分候选，未生成排名。</p>
              </div>
            </div>
          </section>

          <section class="event-band" aria-labelledby="evidence-title">
            <header class="band-heading">
              <div>
                <p class="section-label">EVIDENCE</p>
                <h2 id="evidence-title">诊断依据</h2>
              </div>
              <span class="band-badge">四类证据</span>
            </header>
            <div class="evidence-grid">
              <article class="evidence-column">
                <header>
                  <CheckCircle2 :size="17" aria-hidden="true" />
                  <h3>事实</h3>
                  <span>{{ evidence.facts.length }}</span>
                </header>
                <ul v-if="evidence.facts.length">
                  <li v-for="(item, index) in evidence.facts" :key="`fact-${index}`">
                    <strong>{{ evidenceCodeLabel(item.code) }}</strong>
                    <span v-if="item.metric">{{ metricLabel(item.metric) }}</span>
                    <span v-if="evidenceValue(item)">{{ evidenceValue(item) }}</span>
                    <span v-if="evidenceTemplate(item)">{{ evidenceTemplate(item) }}</span>
                  </li>
                </ul>
                <p v-else>无记录</p>
              </article>
              <article class="evidence-column">
                <header>
                  <Gauge :size="17" aria-hidden="true" />
                  <h3>推断</h3>
                  <span>{{ evidence.inferences.length }}</span>
                </header>
                <ul v-if="evidence.inferences.length">
                  <li v-for="(item, index) in evidence.inferences" :key="`inference-${index}`">
                    <strong>{{ evidenceCodeLabel(item.code) }}</strong>
                    <span v-if="item.metric">{{ metricLabel(item.metric) }}</span>
                    <span v-if="evidenceValue(item)">{{ evidenceValue(item) }}</span>
                    <span v-if="evidenceTemplate(item)">{{ evidenceTemplate(item) }}</span>
                  </li>
                </ul>
                <p v-else>无记录</p>
              </article>
              <article class="evidence-column">
                <header>
                  <XCircle :size="17" aria-hidden="true" />
                  <h3>反证</h3>
                  <span>{{ evidence.counterevidence.length }}</span>
                </header>
                <ul v-if="evidence.counterevidence.length">
                  <li v-for="(item, index) in evidence.counterevidence" :key="`counter-${index}`">
                    <strong>{{ evidenceCodeLabel(item.code) }}</strong>
                    <span v-if="item.metric">{{ metricLabel(item.metric) }}</span>
                    <span v-if="evidenceValue(item)">{{ evidenceValue(item) }}</span>
                    <span v-if="evidenceTemplate(item)">{{ evidenceTemplate(item) }}</span>
                  </li>
                </ul>
                <p v-else>无记录</p>
              </article>
              <article class="evidence-column">
                <header>
                  <CircleAlert :size="17" aria-hidden="true" />
                  <h3>缺失</h3>
                  <span>{{ evidence.missing.length + unknowns.notProvidedStreams.length }}</span>
                </header>
                <ul v-if="evidence.missing.length || unknowns.notProvidedStreams.length">
                  <li
                    v-for="stream in unknowns.notProvidedStreams"
                    :key="`not-provided-${stream}`"
                  >
                    <strong>未提供流</strong>
                    {{ streamLabel(stream) }}
                  </li>
                  <li v-for="item in evidence.missing" :key="`missing-${item}`">
                    <strong>{{ missingLabel(item) }}</strong>
                  </li>
                </ul>
                <p v-else>无记录</p>
              </article>
            </div>
          </section>

          <section class="event-band" aria-labelledby="branches-title">
            <header class="band-heading">
              <div>
                <p class="section-label">BRANCHES</p>
                <h2 id="branches-title">症状分支</h2>
              </div>
              <span class="band-badge">{{ branches.length }} 个分支</span>
            </header>
            <div v-if="branches.length > 0" class="branch-list">
              <article v-for="branch in branches" :key="branch.id" class="branch-row">
                <div class="branch-identity">
                  <span class="branch-icon" aria-hidden="true">
                    <Cpu v-if="branch.kind === 'cpu'" :size="17" />
                    <Database v-else-if="branch.kind === 'app_pool'" :size="17" />
                    <Gauge v-else-if="branch.kind === 'app_threads'" :size="17" />
                    <Database v-else-if="branch.kind === 'connection'" :size="17" />
                    <Gauge v-else-if="branch.kind === 'io'" :size="17" />
                    <Activity v-else :size="17" />
                  </span>
                  <div>
                    <strong>{{ symptomLabel(branch.kind) }}</strong>
                    <span>{{ branchStatusLabel(branch.status) }}</span>
                  </div>
                </div>
                <dl class="branch-times">
                  <div>
                    <dt>开始</dt>
                    <dd>{{ formatDateTime(branch.started_at) }}</dd>
                  </div>
                  <div>
                    <dt>确认</dt>
                    <dd>{{ formatDateTime(branch.confirmed_at) }}</dd>
                  </div>
                  <div>
                    <dt>恢复</dt>
                    <dd>{{ branch.recovered_at ? formatDateTime(branch.recovered_at) : "尚未恢复" }}</dd>
                  </div>
                </dl>
                <div
                  v-if="
                    branch.evidence?.length ||
                    branch.missing?.length ||
                    (branch.recovery && branch.recovery.state !== 'not_started')
                  "
                  class="branch-detail"
                >
                  <p v-if="branch.recovery?.state !== 'not_started'" class="branch-recovery">
                    恢复观测
                    {{ formatNumber((branch.recovery?.healthy_duration_ns || 0) / 1e9, 0) }}
                    / {{ formatNumber((branch.recovery?.required_ns || 0) / 1e9, 0) }} 秒
                    <span v-if="branch.recovery?.interrupt_reason">
                      · {{ missingLabel(branch.recovery.interrupt_reason) }}
                    </span>
                  </p>
                  <ul v-if="branch.evidence?.length || branch.missing?.length" class="branch-evidence-list">
                    <li v-for="(item, index) in branch.evidence || []" :key="`evidence-${branch.id}-${index}`">
                      <strong>{{ evidenceCodeLabel(item.code) }}</strong>
                      <span v-if="item.metric">{{ metricLabel(item.metric) }}</span>
                      <span v-if="item.observed !== null && item.observed !== undefined">
                        {{ formatNumber(item.observed, 3) }}
                      </span>
                    </li>
                    <li v-for="item in branch.missing || []" :key="`missing-${branch.id}-${item}`">
                      <strong>{{ missingLabel(item) }}</strong>
                    </li>
                  </ul>
                </div>
              </article>
            </div>
            <div v-else class="unknown-state">
              <History :size="22" aria-hidden="true" />
              <div>
                <strong>没有可用分支记录</strong>
                <p>事件分支证据缺失。</p>
              </div>
            </div>
          </section>
        </template>
      </template>
    </main>
  </div>
</template>
