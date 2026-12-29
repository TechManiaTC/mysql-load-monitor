<script setup>
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from "vue";
import {
  Activity,
  CheckCircle2,
  CircleAlert,
  ChevronLeft,
  Clock3,
  Cpu,
  Database,
  Gauge,
  History,
  LayoutGrid,
  LogOut,
  Pause,
  Play,
  RefreshCw,
  Rewind,
  Search,
  ServerOff,
  ShieldCheck,
  UserRound,
  X,
} from "@lucide/vue";
import ApplicationPoolPanel from "../components/ApplicationPoolPanel.vue";
import ExecutionList from "../components/ExecutionList.vue";
import {
  getEvents,
  getInstanceActive,
  getInstanceRecent,
  getOverview,
  getSession,
  logout,
} from "../api";
import {
  buildNavigationUrl,
  changeNavigationInstance,
  logoutToLogin,
  navigateToLogin,
  parseNavigationUrl,
  replaceHistoryUrl,
  sanitizeNavigationUrl,
} from "../navigation";
import {
  STATUS_FILTERS,
  filterInstances,
  resolveSelection,
  statusCounts,
} from "../overviewModel.js";
import {
  DEFAULT_RECENT_FILTERS,
  filterRecentStatements,
} from "../executionListModel.js";

const initialUrl = `${window.location.pathname}${window.location.search}`;
const safeInitialUrl = sanitizeNavigationUrl(initialUrl);
if (safeInitialUrl !== initialUrl) {
  try {
    replaceHistoryUrl(safeInitialUrl);
  } catch {
    // Browser history may be unavailable in a restricted embedding.
  }
}
const initialNavigation = parseNavigationUrl(safeInitialUrl) || {
  view: "overview",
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
const navigationContext = ref({
  ...initialNavigation,
  view: "overview",
  event: "",
  from: "",
  to: "",
  at: "",
  template: "",
  cursor: "",
  sqlView: "",
});
const session = ref(null);
const overview = ref(null);
const loading = ref(true);
const overviewRefreshing = ref(false);
const loadError = ref("");
const logoutError = ref("");
const loggingOut = ref(false);
const query = ref(navigationContext.value.query);
const statusFilter = ref(navigationContext.value.status || "all");
const selectedInstanceId = ref(navigationContext.value.instance || "");
const detailPanel = ref(null);
const activeInstance = ref(null);
const activeDocument = ref(null);
const activeLoading = ref(false);
const activeError = ref("");
const detailOpen = ref(false);
const detailMode = ref("live");
const recentDocument = ref(null);
const recentLoading = ref(false);
const recentError = ref("");
const recentFilters = ref({ ...DEFAULT_RECENT_FILTERS });
const refreshInterval = ref(5);
const paused = ref(false);
const homeScroll = ref(0);
let overviewTimer = null;
let activeTimer = null;
let overviewInFlight = false;
let activeInFlightInstance = "";
let recentInFlightInstance = "";
let activeRequestSeq = 0;
let recentRequestSeq = 0;

const instances = computed(() => overview.value?.instances ?? []);
const visibleInstances = computed(() =>
  filterInstances(instances.value, {
    query: query.value,
    status: statusFilter.value,
  }),
);
const filterCounts = computed(() =>
  statusCounts(instances.value, query.value),
);
const selectedInstance = computed(
  () =>
    visibleInstances.value.find(
      (instance) => instance.instance_id === selectedInstanceId.value,
    ) || null,
);
const recentCount = computed(() =>
  filterRecentStatements(
    recentDocument.value?.statements || [],
    recentFilters.value,
  ).length,
);
const instanceCount = computed(
  () => overview.value?.summary?.instances ?? instances.value.length,
);
const activeEventCount = computed(
  () => overview.value?.summary?.active_events ?? 0,
);
const summaryAbnormal = computed(
  () => overview.value?.summary?.abnormal_instances ?? 0,
);
const summaryOffline = computed(
  () =>
    (overview.value?.summary?.offline_instances ?? 0) +
    (overview.value?.summary?.stale_instances ?? 0),
);
const generatedAt = computed(() => formatDateTime(overview.value?.generated_at));
const expiresAt = computed(() => formatDateTime(session.value?.expires_at));
const selectedEvent = computed(() => {
  const instance = selectedInstance.value;
  if (!instance) {
    return null;
  }
  if (instance.active_event?.id) {
    return {
      kind: "active",
      label: "当前事件",
      stateLabel: "当前事件",
      stateClass: "state-active",
      event: instance.active_event,
      hrefId: instance.active_event.id,
    };
  }
  if (instance.current?.unconfirmed_observation_id) {
    return {
      kind: "unconfirmed",
      label: "尚未确认",
      stateLabel: "尚未确认",
      stateClass: "state-unconfirmed",
      event: null,
      hrefId: instance.current.unconfirmed_observation_id,
    };
  }
  const recovered =
    instance.last_recovered_event ||
    (instance.recent_event?.state === "recovered"
      ? instance.recent_event
      : null);
  if (recovered?.id) {
    return {
      kind: "recovered",
      label: "最近恢复",
      stateLabel: "最近恢复",
      stateClass: "state-recovered",
      event: recovered,
      hrefId: recovered.id,
    };
  }
  return null;
});
const selectedEventHref = computed(() => {
  if (!selectedEvent.value?.hrefId) {
    return "";
  }
  return buildNavigationUrl({
    ...overviewNavigationContext(),
    view: "diagnosis",
    event: selectedEvent.value.hrefId,
    instance: selectedInstanceId.value || "",
  });
});
const selectedReplayHref = computed(() => {
  if (!selectedEvent.value?.hrefId || selectedEvent.value.kind === "unconfirmed") {
    return "";
  }
  return buildNavigationUrl({
    ...overviewNavigationContext(),
    view: "replay",
    event: selectedEvent.value.hrefId,
    instance: selectedInstanceId.value || "",
  });
});
const fallbackEvent = computed(() => {
  const events = Array.isArray(overview.value?.events) ? overview.value.events : [];
  const preferredInstance = selectedInstanceId.value || instances.value[0]?.instance_id || "";
  const byInstance = events.filter((item) => !preferredInstance || item.instance_id === preferredInstance);
  const active = byInstance.find((item) => item.state === "active") || events.find((item) => item.state === "active");
  if (active?.id) return active;
  const recovered = byInstance.find((item) => item.state === "recovered") || events.find((item) => item.state === "recovered");
  if (recovered?.id) return recovered;
  return [...byInstance, ...events].find((item) => item.id) || null;
});
const navEventHref = computed(() => {
  if (selectedEventHref.value) return selectedEventHref.value;
  const event = fallbackEvent.value;
  if (!event?.id) return "";
  return buildNavigationUrl({ ...overviewNavigationContext(), view: "diagnosis", event: event.id, instance: event.instance_id || selectedInstanceId.value || "" });
});
const navReplayHref = computed(() => {
  if (selectedReplayHref.value) return selectedReplayHref.value;
  const event = fallbackEvent.value;
  if (!event?.id) return "";
  return buildNavigationUrl({ ...overviewNavigationContext(), view: "replay", event: event.id, instance: event.instance_id || selectedInstanceId.value || "" });
});

const capabilityNames = {
  target_binding: "实例绑定",
  statement_summary: "语句摘要",
  statement_history: "语句历史",
  statement_timing: "语句计时",
  thread_mapping: "线程映射",
  lock_visibility: "锁可见性",
  process_cpu: "进程 CPU",
  activity: "活跃与归属",
  application_probe: "应用探测",
  local_queue: "本地队列",
};
const capabilityStatusLabels = {
  available: "可用",
  partial: "部分",
  disabled: "关闭",
  permission_denied: "缺权",
  timeout: "超时",
  unavailable: "不可用",
  unknown: "未知",
};
const capabilityImpactLabels = {
  none: "无结论影响",
  target_version_unsupported: "非受支持的 MySQL 5.7，目标库结论不可用",
  target_database_unavailable: "目标库不可见，目标库 SQL 结论不可用",
  server_generation_unconfirmed: "服务代次未确认，重连或重启后需复查",
  statement_summary_unavailable: "模板增量不可用，短时高频 SQL 不参与排序",
  statement_summary_permission_denied: "摘要缺权，短时高频 SQL 不参与排序",
  statement_summary_timeout: "摘要探测超时，模板增量不可信",
  statement_summary_disabled: "摘要监控关闭，模板增量不可用",
  statement_summary_unconfirmed: "已读取摘要但未见增量，不得提高置信度",
  statement_history_unavailable: "完成语句与来源样本不可用",
  statement_history_permission_denied: "历史缺权，完成语句与来源样本不可用",
  statement_history_timeout: "历史探测超时，完成语句与来源样本不可用",
  statement_history_disabled: "历史关闭，完成语句与来源样本不可用",
  statement_history_incomplete: "历史覆盖不完整，完成语句与来源可能缺失",
  statement_timing_unavailable: "事件耗时与平均执行时间保持未知",
  statement_timing_permission_denied: "计时缺权，平均执行时间保持未知",
  statement_timing_timeout: "计时探测超时，平均执行时间保持未知",
  statement_timing_disabled: "计时关闭，平均执行时间保持未知",
  statement_timing_unconfirmed: "未见有效计时事件，平均执行时间未确认",
  thread_mapping_unavailable: "线程 CPU 不归属到 MySQL 线程",
  thread_mapping_permission_denied: "线程映射缺权，线程 CPU 不归属",
  thread_mapping_timeout: "线程映射超时，线程 CPU 不归属",
  thread_mapping_disabled: "线程映射关闭，仅保留进程总量与 SQL 工作量",
  thread_mapping_pid_isolated: "PID 命名空间隔离，线程 CPU 不归属",
  thread_mapping_platform_unsupported: "平台不支持 PID 核验，线程 CPU 不归属",
  thread_mapping_unverifiable: "PID 与 TID 不可核验，线程 CPU 不归属",
  thread_mapping_no_os_tid: "缺少 THREAD_OS_ID，线程 CPU 不归属",
  thread_mapping_no_visible_tid: "映射 TID 不可见，线程 CPU 不归属",
  thread_mapping_partial: "部分线程无映射，未映射线程不归属",
  thread_mapping_partial_coverage: "线程插桩或历史覆盖不完整",
  lock_visibility_unavailable: "锁视图不可用，仅报告可见等待症状",
  lock_visibility_permission_denied: "锁视图缺权，不影响 CPU 与模板证据",
  lock_visibility_timeout: "锁视图超时，保留锁证据缺口",
  lock_visibility_partial: "部分锁视图缺失，仅报告可见等待症状",
};
const missingLabels = {
  "performance_schema disabled": "performance_schema 已关闭",
  "target database missing or invisible": "目标库缺失或不可见",
  "unsupported server version": "MySQL 版本不受支持",
  "server generation unavailable": "服务代次不可用",
  "statements_digest consumer or statement instruments disabled":
    "摘要消费者或语句插桩关闭",
  "no statement summary increment observed": "未观察到摘要增量",
  "statement current and history consumers disabled": "当前与历史消费者关闭",
  "events_statements_current consumer disabled": "当前语句消费者关闭",
  "events_statements_history consumer disabled": "语句历史消费者关闭",
  "events_statements_history_long consumer disabled": "长历史消费者关闭",
  "no threads with statement instrumentation": "线程未启用语句插桩",
  "no threads with statement history enabled": "线程未启用语句历史",
  partial_thread_instrumentation: "部分线程未启用语句插桩",
  partial_thread_history: "部分线程未启用语句历史",
  partial_thread_visibility: "部分映射 TID 不可见",
  "no per-thread statement history records observed": "未观察到线程历史记录",
  "no statement history long records observed": "未观察到长历史记录",
  "statement timing instruments disabled": "语句计时插桩关闭",
  "no timed statement event observed": "未观察到计时语句事件",
  "no THREAD_OS_ID mapping observed": "未观察到 THREAD_OS_ID 映射",
  "PID namespace isolated from Agent": "PID 命名空间隔离",
  "PID namespace verification unsupported on non-Linux Agent":
    "当前平台不支持 PID 核验",
  "PID namespace unverifiable by Agent": "PID 命名空间不可核验",
  "no mapped OS TIDs visible in Agent PID namespace": "映射 OS TID 均不可见",
  "some threads lack THREAD_OS_ID": "部分线程缺少 THREAD_OS_ID",
  "some lock views unavailable": "部分锁视图不可用",
  capability_reason_unavailable: "能力缺失原因已脱敏",
};
const missingPrefixLabels = [
  ["statement summary probe ", "摘要探测"],
  ["statement history consumer probe ", "历史消费者探测"],
  ["statement history probe ", "历史探测"],
  ["current statements table ", "当前语句表"],
  ["statement history table ", "语句历史表"],
  ["statement history long table ", "长语句历史表"],
  ["thread instrumentation metadata ", "线程插桩元数据"],
  ["statement timing metadata probe ", "计时元数据探测"],
  ["statement timing source probe ", "计时来源探测"],
  ["threads table probe ", "线程表探测"],
  ["lock views ", "锁视图"],
];
const budgetStatusLabels = {
  normal: "正常",
  downshifted: "已降频",
  stopped: "已停止",
};
const budgetTierLabels = {
  normal: "常态",
  elevated: "提频",
  sustained: "持续",
  degraded: "降级",
};
const budgetProtectionLabels = {
  normal: "正常",
  history_off: "历史暂停",
  summary_slow: "摘要降频",
  stopped: "停止",
};
const budgetReasonLabels = {
  in_flight: "任务尚未结束",
  after_timeout: "超时后跳过",
  task_timeout: "任务超时",
  task_error: "任务失败",
  task_metrics_missing: "缺少任务指标",
  slow_pair: "连续慢任务",
  budget_recovered: "预算恢复",
  trigger_entered: "进入提频",
  trigger_cleared: "退出提频",
  dense_window_expired: "最密窗口结束",
  history_text_suspended: "历史与来源暂停",
  summary_slowed: "摘要已降频",
  activity_slowed: "活跃采集已降频",
  lock_slowed: "锁采集已降频",
  budget_exhausted: "预算耗尽",
};
const taskLabels = {
  process: "进程 CPU",
  activity: "活跃与归属",
  global: "全局状态",
  digest: "模板摘要",
  history: "历史与来源",
  lock: "锁与事务",
};
const statusLabels = {
  abnormal: "当前异常",
  normal: "正常无事件",
  offline: "失联",
  stale: "旧数据",
  recovered: "最近恢复",
  never_sampled: "从未采样",
};
const statusIcons = {
  abnormal: CircleAlert,
  normal: CheckCircle2,
  offline: ServerOff,
  stale: Clock3,
  recovered: History,
  never_sampled: Database,
};
const statusReasonLabels = {
  active_event_cpu: "CPU 持续异常",
  active_event_lock: "锁等待异常",
  active_event_connection: "连接压力异常",
  active_event_io: "I/O 压力异常",
  active_event_workload: "工作量异常",
  active_event_app_pool: "应用取连接受阻",
  active_event_app_threads: "应用请求线程压力",
  active_event_unknown: "当前异常事件",
  unconfirmed_observation: "异常观察尚未确认",
  database_disconnected: "数据库连接已断开",
  collection_failed: "采集失败",
  heartbeat_stale: "超过 30 秒未采集",
  observation_stale: "安全观察超过 30 秒未更新",
  recent_recovery: "最近 24 小时内恢复",
  no_recent_event: "最近 24 小时无异常",
  never_sampled: "尚未收到首次采集",
  no_observation: "已上报但尚无安全观察",
  offline: "采集离线",
};
const samplingStatusLabels = {
  ok: "采样正常",
  partial: "采样部分可用",
  degraded: "采样降级",
  unknown: "质量未知",
};
const qualityFlagLabels = {
  sampling_gap: "采样缺口",
  collection_failed: "采集失败",
  database_disconnected: "数据库断开",
  clock_uncertain: "时钟不确定",
  server_generation_changed: "服务代次变化",
  budget_downshifted: "预算降频",
  budget_stopped: "预算停止",
  application_disabled: "应用监控关闭",
  application_degraded: "应用观测降级",
  queue_pressure: "队列压力",
  observation_truncated: "观测截断",
  capability_degraded: "能力受限",
};
const gapReasonLabels = {
  missing_sequence: "缺失采集序号",
  sampling_gap: "采样空洞",
  collection_failed: "采集失败",
  database_disconnected: "数据库断开",
  clock_uncertain: "时钟不确定",
  monotonic_regression: "单调时钟回退",
  server_generation_changed: "服务代次变化",
};
const eventSymptomLabels = {
  cpu: "CPU 症状",
  lock: "锁等待",
  connection: "连接压力",
  io: "I/O 压力",
  workload: "工作量变化",
  app_pool: "应用取连接受阻",
  app_threads: "应用请求线程压力",
  unknown: "未知症状",
};

function overviewNavigationContext() {
  return {
    ...navigationContext.value,
    view: "overview",
    event: "",
    from: "",
    to: "",
    at: "",
    template: "",
    cursor: "",
    sqlView: "",
    instance: selectedInstanceId.value || "",
    query: query.value.trim(),
    status: statusFilter.value === "all" ? "" : statusFilter.value,
  };
}

function syncOverviewURL() {
  const nextHref = buildNavigationUrl(overviewNavigationContext());
  const parsed = parseNavigationUrl(nextHref);
  if (parsed) {
    navigationContext.value = {
      ...navigationContext.value,
      instance: parsed.instance,
      query: parsed.query,
      status: parsed.status,
      view: "overview",
      event: "",
      from: "",
      to: "",
      at: "",
      template: "",
      cursor: "",
      sqlView: "",
    };
  }
  try {
    if (`${window.location.pathname}${window.location.search}` !== nextHref) {
      replaceHistoryUrl(nextHref);
    }
  } catch {
    // URL synchronization is optional for embedded or restricted browsers.
  }
}

function closeActiveStatements() {
  activeInstance.value = null;
  activeDocument.value = null;
  activeError.value = "";
  activeLoading.value = false;
  recentDocument.value = null;
  recentError.value = "";
  recentLoading.value = false;
}

function ensureSelection() {
  if (!overview.value) {
    return;
  }
  if (!detailOpen.value) {
    if (
      selectedInstanceId.value &&
      !visibleInstances.value.some(
        (instance) => instance.instance_id === selectedInstanceId.value,
      )
    ) {
      selectedInstanceId.value = "";
    }
    syncOverviewURL();
    return;
  }
  selectedInstanceId.value =
    resolveSelection(visibleInstances.value, selectedInstanceId.value) || "";
  syncOverviewURL();
  if (
    activeInstance.value &&
    activeInstance.value.instance_id !== selectedInstanceId.value
  ) {
    closeActiveStatements();
  }
}

watch([query, statusFilter], ensureSelection);
watch(visibleInstances, ensureSelection);
watch(selectedInstanceId, (instanceId) => {
  syncOverviewURL();
  if (activeInstance.value && activeInstance.value.instance_id !== instanceId) {
    closeActiveStatements();
  }
});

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

function formatShortTime(value) {
  if (!value) {
    return "尚未上报";
  }
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    return "—";
  }
  return new Intl.DateTimeFormat("zh-CN", {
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

function formatInteger(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  return formatNumber(value, 0);
}

function formatPercent(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  return `${formatNumber(Number(value) * 100, 1)}%`;
}

function formatCores(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  return `${formatNumber(value, 2)} 核`;
}

function formatRate(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  return `${formatNumber(value, 2)} 次/秒`;
}

function formatCardRate(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) return "—";
  return formatNumber(value, 0);
}
function clockOnly(value) {
  if (!value) return "—";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? "—" : date.toTimeString().slice(0, 8);
}
function cardStatus(instance) {
  if (instance.status === "abnormal") return { label: "高负载", color: "#d46116" };
  if (instance.status === "offline" || instance.status === "stale") return { label: instance.status === "stale" ? "旧数据" : "离线", color: "#8492a4" };
  if (instance.status === "recovered") return { label: "最近恢复", color: "#205ee5" };
  if (instance.status === "never_sampled") return { label: "未采样", color: "#8492a4" };
  if (instance.status === "normal") return { label: "正常", color: "#098763" };
  return { label: statusLabel(instance.status), color: "#617186" };
}
function cpuMissingReason(instance) {
  const missing = latestCPU(instance)?.missing || [];
  if (missing.length) return missing.join("、");
  if (instance.status === "offline" || instance.status === "stale") return "实例离线或数据过期";
  return "CPU 不可用";
}

function ioObservationLabel(value) {
  const labels = {
    baseline: "基线",
    normal: "未见压力",
    elevated: "同步压力异常",
    restricted: "证据受限",
    server_restarted: "新代次",
    counter_regression: "计数回退",
    sampling_gap: "采样空洞",
    unavailable: "不可用",
  };
  return labels[value] || value || "未知";
}

function statusLabel(status) {
  return statusLabels[status] || status || "未知状态";
}

function statusIcon(status) {
  return statusIcons[status] || Database;
}

function statusReasonText(instance) {
  return (
    statusReasonLabels[instance?.status_reason] ||
    instance?.status_reason ||
    "状态原因未知"
  );
}

function samplingStatusLabel(status) {
  return samplingStatusLabels[status] || status || "质量未知";
}

function qualityFlagLabel(flag) {
  return qualityFlagLabels[flag] || flag;
}

function gapReasonLabel(reason) {
  return gapReasonLabels[reason] || reason;
}

function eventSymptomLabel(symptom) {
  return eventSymptomLabels[symptom] || symptom || "未知症状";
}

function capabilityItems(instance) {
  return Array.isArray(instance?.capability_details)
    ? instance.capability_details
    : [];
}

function capabilityHeadline(instance) {
  const items = capabilityItems(instance);
  if (items.length > 0) {
    const counts = new Map();
    for (const item of items) {
      const status = item.status || "unknown";
      counts.set(status, (counts.get(status) || 0) + 1);
    }
    return [...counts.entries()]
      .map(
        ([status, count]) =>
          `${capabilityStatusLabels[status] || capabilityStatusLabels.unknown} ${count}`,
      )
      .join(" · ");
  }
  const summary = instance?.capability_summary;
  if (!summary?.status) {
    return "尚未自检";
  }
  if (summary.status === "partial") {
    const missingCount = summary.missing?.length || 0;
    return missingCount > 0 ? `部分可用 · 受限 ${missingCount}` : "部分可用";
  }
  return capabilityStatusLabels[summary.status] || summary.status;
}

function capabilityName(name) {
  return capabilityNames[name] || name || "未知能力";
}

function capabilityStatusLabel(status) {
  return capabilityStatusLabels[status] || status || "未知";
}

function missingLabel(value) {
  if (missingLabels[value]) {
    return missingLabels[value];
  }
  for (const [prefix, label] of missingPrefixLabels) {
    if (value.startsWith(prefix)) {
      const suffix = value.slice(prefix.length);
      return `${label}${capabilityStatusLabels[suffix] || suffix}`;
    }
  }
  return value;
}

function impactLabel(value) {
  return capabilityImpactLabels[value] || value;
}

function budgetStatusLabel(state) {
  if (!state) {
    return "未上报";
  }
  return budgetStatusLabels[state.status] || state.status || "未知";
}

function budgetReasonText(state) {
  if (!state) {
    return "";
  }
  return (state.reasons || [])
    .map((reason) => budgetReasonLabels[reason] || reason)
    .join("、");
}

function stoppedTaskText(state) {
  if (!state) {
    return "";
  }
  return (state.stopped_tasks || [])
    .map((task) => taskLabels[task] || task)
    .join("、");
}

function samplingFlagsText(instance) {
  const flags = instance?.sampling_quality?.flags || [];
  if (flags.length === 0) {
    return "无采样质量告警";
  }
  return flags.map(qualityFlagLabel).join("、");
}

function gapCount(instance) {
  return Number(instance?.sampling_quality?.gap_count ?? 0);
}

function lastGap(instance) {
  const gaps = Array.isArray(instance?.gaps) ? instance.gaps : [];
  return gaps.length > 0 ? gaps[gaps.length - 1] : null;
}

function lastGapReasonText(instance) {
  const gap = lastGap(instance);
  if (!gap) {
    return "";
  }
  return (gap.reasons || []).map(gapReasonLabel).join("、");
}

function latestItem(values) {
  return Array.isArray(values) && values.length > 0
    ? values[values.length - 1]
    : null;
}

function latestCPU(instance) {
  const current = instance?.current?.cpu;
  if (
    current &&
    (current.observed_at ||
      current.mysql_cores !== undefined ||
      current.mysql_utilization !== undefined)
  ) {
    return current;
  }
  return latestItem(instance?.trend?.cpu) || null;
}

function latestWorkload(instance) {
  return latestItem(instance?.trend?.target_workload);
}

function latestActivity(instance) {
  return latestItem(instance?.trend?.activity);
}

function latestActiveExecutions(instance) {
  return latestItem(instance?.trend?.active_executions);
}

function clamp(value, minimum, maximum) {
  return Math.min(maximum, Math.max(minimum, value));
}

function timestamp(value) {
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : NaN;
}

function hasSamplingGap(point) {
  return Array.isArray(point?.quality?.flags)
    ? point.quality.flags.includes("sampling_gap")
    : false;
}

function plotSeries(
  points,
  valueKey,
  trend,
  width,
  height,
  padding,
  fixedMaximum = null,
) {
  const from = timestamp(trend?.from);
  const to = timestamp(trend?.to);
  const resolutionMilliseconds =
    Math.max(1, Number(trend?.resolution_seconds) || 15) * 1000;
  const values = (Array.isArray(points) ? points : [])
    .map((point) => ({
      at: timestamp(point?.at),
      value: Number(point?.[valueKey]),
      point,
    }))
    .filter(
      (item) =>
        Number.isFinite(item.at) &&
        item.value !== null &&
        Number.isFinite(item.value),
    );
  if (values.length === 0) {
    return { segments: [], dots: [], hasData: false };
  }
  const start = Number.isFinite(from) ? from : values[0].at;
  const end = Number.isFinite(to) ? to : values[values.length - 1].at;
  const span = Math.max(end - start, 1);
  const maximum =
    fixedMaximum ?? Math.max(...values.map((item) => item.value), 1e-9);
  const dots = values.map((item) => {
    const x = padding + clamp((item.at - start) / span, 0, 1) * (width - padding * 2);
    const y =
      height -
      padding -
      clamp(item.value / maximum, 0, 1) * (height - padding * 2);
    return { x, y, at: item.at, value: item.value, point: item.point };
  });
  const segments = [];
  let current = [];
  let previous = null;
  for (const dot of dots) {
    const broken =
      previous &&
      (dot.at - previous.at > resolutionMilliseconds * 1.9 ||
        hasSamplingGap(dot.point));
    if (broken && current.length > 0) {
      segments.push(current);
      current = [];
    }
    current.push(dot);
    previous = dot;
  }
  if (current.length > 0) {
    segments.push(current);
  }
  return {
    segments: segments.map((segment) => ({
      points: segment
        .map((dot) => `${dot.x.toFixed(1)},${dot.y.toFixed(1)}`)
        .join(" "),
      dots: segment,
    })),
    dots,
    hasData: true,
  };
}

function cpuPlot(instance, width, height, padding) {
  return plotSeries(
    instance?.trend?.cpu,
    "mysql_utilization",
    instance?.trend,
    width,
    height,
    padding,
    1,
  );
}

function cpuSparkPlot(instance, width, height, padding) {
  return plotSeries(
    instance?.trend?.cpu,
    "mysql_utilization",
    instance?.trend,
    width,
    height,
    padding,
  );
}

function workloadPlot(instance, width, height, padding) {
  return plotSeries(
    instance?.trend?.target_workload,
    "completions_per_second",
    instance?.trend,
    width,
    height,
    padding,
  );
}

function activityPlot(instance, width, height, padding) {
  return plotSeries(
    instance?.trend?.activity,
    "threads_running",
    instance?.trend,
    width,
    height,
    padding,
  );
}

function returnToLogin() {
  navigateToLogin(`${window.location.pathname}${window.location.search}`);
}

async function loadOverview() {
  if (overviewInFlight) return;
  overviewInFlight = true;
  if (overview.value) overviewRefreshing.value = true;
  else loading.value = true;
  loadError.value = "";
  try {
    const [sessionDocument, overviewDocument, eventsResult] = await Promise.all([
      getSession(),
      getOverview(),
      getEvents().catch(() => null),
    ]);
    session.value = sessionDocument;
    overview.value = {
      ...overviewDocument,
      events: Array.isArray(overviewDocument?.events) && overviewDocument.events.length
        ? overviewDocument.events
        : Array.isArray(eventsResult?.events)
          ? eventsResult.events
          : [],
    };
    ensureSelection();
  } catch (error) {
    if (error.status === 401) {
      returnToLogin();
      return;
    }
    if (!overview.value) loadError.value = "无法读取观测状态，请重试";
  } finally {
    overviewInFlight = false;
    loading.value = false;
    overviewRefreshing.value = false;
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

async function loadActiveStatements() {
  if (!activeInstance.value?.instance_id) {
    return;
  }
  const requestedInstanceId = activeInstance.value.instance_id;
  if (activeInFlightInstance === requestedInstanceId) return;
  activeInFlightInstance = requestedInstanceId;
  const seq = ++activeRequestSeq;
  activeLoading.value = true;
  activeError.value = "";
  try {
    const document = await getInstanceActive(requestedInstanceId);
    if (
      seq === activeRequestSeq &&
      activeInstance.value?.instance_id === requestedInstanceId
    ) {
      activeDocument.value = document;
    }
  } catch (error) {
    if (error.status === 401) {
      returnToLogin();
      return;
    }
    if (
      seq === activeRequestSeq &&
      activeInstance.value?.instance_id === requestedInstanceId
    ) {
      activeError.value =
        error.status === 404
          ? "实例不存在或当前不可读取"
          : "无法读取活跃语句，请重试";
    }
  } finally {
    if (activeInFlightInstance === requestedInstanceId) {
      activeInFlightInstance = "";
    }
    if (
      seq === activeRequestSeq &&
      activeInstance.value?.instance_id === requestedInstanceId
    ) {
      activeLoading.value = false;
    }
  }
}

async function loadRecentStatements() {
  if (!activeInstance.value?.instance_id) return;
  const requestedInstanceId = activeInstance.value.instance_id;
  if (recentInFlightInstance === requestedInstanceId) return;
  recentInFlightInstance = requestedInstanceId;
  const seq = ++recentRequestSeq;
  recentLoading.value = true;
  recentError.value = "";
  try {
    const document = await getInstanceRecent(requestedInstanceId);
    if (
      seq === recentRequestSeq &&
      activeInstance.value?.instance_id === requestedInstanceId
    ) {
      recentDocument.value = document;
    }
  } catch (error) {
    if (error.status === 401) {
      returnToLogin();
      return;
    }
    if (
      seq === recentRequestSeq &&
      activeInstance.value?.instance_id === requestedInstanceId
    ) {
      recentError.value = error.status === 404 ? "实例不存在或当前不可读取" : "无法读取最近执行，请重试";
    }
  } finally {
    if (recentInFlightInstance === requestedInstanceId) {
      recentInFlightInstance = "";
    }
    if (
      seq === recentRequestSeq &&
      activeInstance.value?.instance_id === requestedInstanceId
    ) {
      recentLoading.value = false;
    }
  }
}

function openActiveStatements(instance) {
  selectInstance(instance);
  activeInstance.value = instance;
  activeDocument.value = null;
  activeError.value = "";
  void loadActiveStatements();
}

function enterInstance(instance) {
  homeScroll.value = window.scrollY || 0;
  detailOpen.value = true;
  detailMode.value = "live";
  refreshInterval.value = 3;
  paused.value = false;
  selectInstance(instance);
  activeInstance.value = instance;
  activeDocument.value = null;
  recentDocument.value = null;
  recentFilters.value = { ...DEFAULT_RECENT_FILTERS };
  activeError.value = "";
  recentError.value = "";
  stopPolling();
  void loadActiveStatements();
  void loadRecentStatements();
  startPolling();
  window.scrollTo(0, 0);
}

function backToOverview() {
  detailOpen.value = false;
  closeActiveStatements();
  recentDocument.value = null;
  refreshInterval.value = 5;
  stopPolling();
  void loadOverview();
  startPolling();
  void nextTick(() => window.scrollTo(0, homeScroll.value || 0));
}

function switchDetailMode(mode) {
  detailMode.value = mode;
  refreshInterval.value = mode === "recent" ? 5 : 3;
  stopPolling();
  if (mode === "recent") void loadRecentStatements();
  else void loadActiveStatements();
  startPolling();
}

function togglePaused() {
  paused.value = !paused.value;
  if (!paused.value) void refreshCurrent();
}

async function refreshCurrent() {
  if (detailOpen.value) {
    await Promise.all([
      loadActiveStatements(),
      loadRecentStatements(),
    ]);
  } else {
    await loadOverview();
  }
}

function updateRecentFilters(filters) {
  recentFilters.value = {
    ...DEFAULT_RECENT_FILTERS,
    ...filters,
  };
}

function stopPolling() {
  if (overviewTimer) clearInterval(overviewTimer);
  if (activeTimer) clearInterval(activeTimer);
  overviewTimer = null;
  activeTimer = null;
}

function startPolling() {
  stopPolling();
  const tick = () => {
    if (paused.value || document.hidden) return;
    void refreshCurrent();
  };
  if (detailOpen.value) activeTimer = setInterval(tick, Math.max(1, refreshInterval.value) * 1000);
  else overviewTimer = setInterval(tick, Math.max(1, refreshInterval.value) * 1000);
}

function onVisibilityChange() {
  if (!document.hidden && !paused.value) void refreshCurrent();
}

function clearFilters() {
  query.value = "";
  statusFilter.value = "all";
}

function selectInstance(instance) {
  const next = changeNavigationInstance(
    overviewNavigationContext(),
    instance?.instance_id || "",
  );
  navigationContext.value = next;
  selectedInstanceId.value = next.instance || "";
  syncOverviewURL();
  if (!detailOpen.value && window.innerWidth <= 980) {
    void nextTick(() => {
      detailPanel.value?.scrollIntoView({
        behavior: window.matchMedia("(prefers-reduced-motion: reduce)").matches
          ? "auto"
          : "smooth",
        block: "start",
      });
    });
  }
}

onMounted(async () => {
  await loadOverview();
  if (navigationContext.value.instance && selectedInstance.value) {
    detailOpen.value = true;
    detailMode.value = "live";
    refreshInterval.value = 3;
    activeInstance.value = selectedInstance.value;
    void loadActiveStatements();
    void loadRecentStatements();
  }
  startPolling();
  document.addEventListener("visibilitychange", onVisibilityChange);
});
onBeforeUnmount(() => {
  stopPolling();
  document.removeEventListener("visibilitychange", onVisibilityChange);
});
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
          <span class="nav-item is-active" aria-current="page">
            <LayoutGrid :size="16" aria-hidden="true" />
            实例总览
          </span>
          <a
            v-if="navEventHref"
            class="nav-item nav-link"
            :href="navEventHref"
          >
            <Activity :size="16" aria-hidden="true" />
            异常诊断
          </a>
          <a v-else class="nav-item nav-link" href="/events/no-event">
            <Activity :size="16" aria-hidden="true" />
            异常诊断
          </a>
          <a
            v-if="navReplayHref"
            class="nav-item nav-link"
            :href="navReplayHref"
          >
            <Rewind :size="16" aria-hidden="true" />
            现场回放
          </a>
          <a v-else class="nav-item nav-link" href="/events/no-event/replay">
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

    <main class="overview-page patrol-page">
      <button v-if="detailOpen" type="button" class="back-link" @click="backToOverview">
        <ChevronLeft :size="17" aria-hidden="true" />实例总览
      </button>
      <header class="page-heading patrol-heading">
        <div class="page-title-row">
          <h1>{{ detailOpen ? (selectedInstance?.alias || "实例详情") : "实例总览" }}</h1>
          <span v-if="detailOpen && selectedInstance" class="card-status" :style="{ '--tone': cardStatus(selectedInstance).color }">
            {{ cardStatus(selectedInstance).label }}
          </span>
        </div>
        <div class="heading-actions">
          <time class="page-clock">{{ detailOpen ? clockOnly(detailMode === 'recent' ? recentDocument?.generated_at : activeDocument?.generated_at) : clockOnly(overview?.generated_at) }}</time>
          <select v-model.number="refreshInterval" class="refresh-select" aria-label="刷新间隔" @change="startPolling">
            <option :value="3">3 秒</option>
            <option :value="5">5 秒</option>
            <option :value="10">10 秒</option>
            <option :value="30">30 秒</option>
          </select>
          <button class="control-button" type="button" :aria-label="paused ? '继续' : '暂停'" :title="paused ? '继续' : '暂停'" @click="togglePaused">
            <Play v-if="paused" :size="16" aria-hidden="true" /><Pause v-else :size="16" aria-hidden="true" />{{ paused ? "继续" : "暂停" }}
          </button>
          <button class="control-button icon-only" type="button" aria-label="刷新" title="刷新" :disabled="loading || overviewRefreshing || activeLoading || recentLoading" @click="refreshCurrent">
            <RefreshCw :class="{ spin: loading || overviewRefreshing || activeLoading || recentLoading }" :size="17" aria-hidden="true" />
          </button>
        </div>
      </header>

      <p v-if="logoutError" class="inline-error" role="alert">
        <CircleAlert :size="16" aria-hidden="true" />
        {{ logoutError }}
      </p>

      <section v-if="loading" class="loading-state" aria-live="polite">
        <RefreshCw class="spin" :size="20" aria-hidden="true" />
        正在读取观测状态
      </section>

      <section v-else-if="loadError" class="error-state" role="alert">
        <CircleAlert :size="22" aria-hidden="true" />
        <div>
          <h2>{{ loadError }}</h2>
          <button class="secondary-button" type="button" @click="loadOverview">
            <RefreshCw :size="16" aria-hidden="true" />
            重新读取
          </button>
        </div>
      </section>

      <template v-else>
        <template v-if="!detailOpen">
          <div class="home-bar">
            <div class="home-tabs" role="group" aria-label="实例状态">
              <button
                v-for="filter in STATUS_FILTERS"
                :key="filter.key"
                type="button"
                :class="{ on: statusFilter === filter.key }"
                :aria-pressed="statusFilter === filter.key"
                @click="statusFilter = filter.key"
              >
                {{ filter.key === 'all' ? '全部实例' : filter.label }}<span v-if="filter.key === 'all'" class="tab-count">{{ filterCounts[filter.key] }}</span>
              </button>
            </div>
            <label class="home-search">
              <Search :size="17" aria-hidden="true" />
              <input v-model="query" type="search" placeholder="搜索实例" aria-label="搜索实例名称或编号" />
            </label>
          </div>
          <div v-if="instances.length === 0" class="panel empty-panel">暂无实例</div>
          <div v-else-if="visibleInstances.length === 0" class="panel empty-panel">没有匹配的实例</div>
          <div v-else class="instance-grid" aria-label="已注册实例">
            <article
              v-for="instance in visibleInstances"
              :key="instance.instance_id"
              class="instance-card"
              tabindex="0"
              role="link"
              :aria-label="`查看 ${instance.alias} 的 SQL`"
              @click="enterInstance(instance)"
              @keydown.enter="enterInstance(instance)"
            >
              <div class="card-top">
                <span class="card-db"><Database :size="19" aria-hidden="true" /></span>
                <strong class="card-name">{{ instance.alias }}</strong>
                <span class="card-status" :style="{ '--tone': cardStatus(instance).color }">{{ cardStatus(instance).label }}</span>
              </div>
              <div class="card-chart" :title="cpuMissingReason(instance)">
                <svg v-if="cpuSparkPlot(instance, 188, 55, 3).hasData" viewBox="0 0 188 55" preserveAspectRatio="none" aria-hidden="true">
                  <defs>
                    <linearGradient :id="`cpu-${instance.instance_id}`" x2="0" y2="1">
                      <stop :stop-color="instance.status === 'abnormal' ? '#ee892b' : '#3678ee'" stop-opacity=".22" />
                      <stop :stop-color="instance.status === 'abnormal' ? '#ee892b' : '#3678ee'" stop-opacity="0" />
                    </linearGradient>
                  </defs>
                  <g v-for="(segment, segmentIndex) in cpuSparkPlot(instance, 188, 55, 3).segments" :key="segmentIndex">
                    <polygon v-if="segment.dots.length > 1" :points="`0,55 ${segment.points} 188,55`" :fill="`url(#cpu-${instance.instance_id})`" />
                    <polyline v-if="segment.dots.length > 1" :points="segment.points" fill="none" :stroke="instance.status === 'abnormal' ? '#ee892b' : '#3678ee'" stroke-width="1.7" vector-effect="non-scaling-stroke" stroke-linejoin="round" stroke-linecap="round" />
                    <circle v-for="(dot, dotIndex) in segment.dots" :key="dotIndex" :cx="dot.x" :cy="dot.y" r="1.4" :fill="instance.status === 'abnormal' ? '#ee892b' : '#3678ee'" />
                  </g>
                </svg>
                <span v-else class="muted">{{ latestCPU(instance) ? 'CPU 不可用' : '—' }}</span>
              </div>
              <dl class="card-metrics">
                <div><dt>CPU</dt><dd :class="{ hot: instance.status === 'abnormal' && latestCPU(instance)?.mysql_utilization !== undefined }">{{ latestCPU(instance)?.mysql_utilization !== undefined && latestCPU(instance)?.mysql_utilization !== null ? formatPercent(latestCPU(instance).mysql_utilization) : '—' }}</dd></div>
                <div title="目标库每秒可见的已完成语句数"><dt>目标库 SQL/s</dt><dd>{{ instance.status === 'offline' || instance.status === 'stale' || instance.status === 'never_sampled' ? '—' : formatCardRate(latestWorkload(instance)?.completions_per_second) }}</dd></div>
                <div :title="latestActivity(instance)?.max_connections ? `实例当前连接数，上限 ${formatInteger(latestActivity(instance).max_connections)}` : '实例当前连接数'"><dt>连接数</dt><dd>{{ instance.status === 'offline' || instance.status === 'stale' || instance.status === 'never_sampled' ? '—' : formatInteger(latestActivity(instance)?.threads_connected) }}</dd></div>
                <div><dt>活跃 SQL</dt><dd>{{ instance.status === 'offline' || instance.status === 'stale' || instance.status === 'never_sampled' ? '—' : formatInteger(latestActiveExecutions(instance)?.active_executions) }}</dd></div>
              </dl>
            </article>
          </div>
        </template>
        <template v-else>
          <p v-if="activeError && detailMode === 'live'" class="inline-error" role="alert">{{ activeError }}</p>
          <p v-if="recentError && detailMode === 'recent'" class="inline-error" role="alert">{{ recentError }}</p>
          <ExecutionList
            v-if="detailMode === 'live'"
            mode="live"
            :statements="activeDocument?.statements || []"
            :disconnected="activeDocument?.disconnected || activeDocument?.freshness === 'stale'"
          >
            <template #tabs>
              <div class="home-tabs detail-tabs" role="tablist" aria-label="执行列表">
                <button type="button" role="tab" :class="{ on: detailMode === 'live' }" :aria-selected="detailMode === 'live'" @click="switchDetailMode('live')">正在执行 <span class="tab-count">{{ activeDocument?.statements?.length ?? latestActiveExecutions(selectedInstance)?.active_executions ?? 0 }}</span></button>
                <button type="button" role="tab" :class="{ on: detailMode === 'recent' }" :aria-selected="detailMode === 'recent'" @click="switchDetailMode('recent')">最近执行 <span class="tab-count">{{ recentDocument ? recentCount : "—" }}</span></button>
              </div>
            </template>
          </ExecutionList>
          <ExecutionList
            v-else
            mode="recent"
            :statements="recentDocument?.statements || []"
            :disconnected="recentDocument?.disconnected || recentDocument?.freshness === 'stale'"
            :target-database="selectedInstance?.target_database || ''"
            :initial-scope-filter="recentFilters.scopeFilter"
            :initial-business-only="recentFilters.businessOnly"
            :initial-window-minutes="recentFilters.windowMinutes"
            :initial-min-elapsed-ms="recentFilters.minElapsedMs"
            :initial-query="recentFilters.query"
            @filters-change="updateRecentFilters"
          >
            <template #tabs>
              <div class="home-tabs detail-tabs" role="tablist" aria-label="执行列表">
                <button type="button" role="tab" :class="{ on: detailMode === 'live' }" :aria-selected="detailMode === 'live'" @click="switchDetailMode('live')">正在执行 <span class="tab-count">{{ activeDocument?.statements?.length ?? latestActiveExecutions(selectedInstance)?.active_executions ?? 0 }}</span></button>
                <button type="button" role="tab" :class="{ on: detailMode === 'recent' }" :aria-selected="detailMode === 'recent'" @click="switchDetailMode('recent')">最近执行 <span class="tab-count">{{ recentDocument ? recentCount : "—" }}</span></button>
              </div>
            </template>
          </ExecutionList>
          <div v-if="selectedInstance" class="secondary-entry">
            <span>{{ selectedInstance.instance_number }} · {{ selectedInstance.target_database || '—' }}</span>
            <a v-if="selectedEventHref" :href="selectedEventHref">异常诊断</a>
            <a v-if="selectedReplayHref" :href="selectedReplayHref">现场回放</a>
            <span>{{ statusReasonText(selectedInstance) }}</span>
          </div>
        </template>
      </template>

    </main>

  </div>
</template>

<style scoped>
.back-link{display:inline-flex;align-items:center;gap:10px;margin-bottom:18px;color:#506480;font-size:14px;background:none;border:0;padding:0}
.back-link:hover{color:var(--blue)}
.page-title-row{display:flex;align-items:center;gap:10px;flex-wrap:wrap}
.page-clock{color:var(--muted);font-size:14px}
.refresh-select{height:38px;background:#fff;border:1px solid #dae1eb;border-radius:8px;padding:0 11px;font-size:14px}
.refresh-select:hover{border-color:#92b6ff}
.control-button{display:inline-flex;align-items:center;justify-content:center;gap:6px;height:38px;padding:0 11px;background:#fff;border:1px solid #dae1eb;border-radius:8px;font-size:14px;cursor:pointer}
.control-button:hover{border-color:#92b6ff}
.control-button.icon-only{width:38px;padding:0}
.home-bar{display:flex;align-items:center;gap:10px;margin:24px 0 16px;min-height:42px;flex-wrap:wrap}
.home-tabs{display:flex;align-items:center;gap:26px;height:52px}
.home-tabs button{height:100%;font-weight:600;border-bottom:3px solid transparent;padding-top:3px;color:#56677c;background:none;border-top:0;border-left:0;border-right:0;cursor:pointer}
.home-tabs button.on{border-bottom-color:var(--blue);color:var(--blue)}
.tab-count{background:#e8edf5;color:#536681;font-size:13px;padding:1px 8px;border-radius:9px;margin-left:6px}
.home-tabs button.on .tab-count{color:#205ee5;background:#e4edff}
.home-search{display:flex;align-items:center;gap:10px;height:38px;background:#fff;border:1px solid #dae1eb;border-radius:8px;padding:0 11px;font-size:14px;color:var(--muted);margin-left:auto}
.home-search:focus-within{border-color:#92b6ff}
.home-search input{outline:0;width:180px;min-width:0;border:0;background:none}
.instance-grid{display:grid;grid-template-columns:repeat(3,1fr);gap:18px}
.instance-card{background:#fff;border:1px solid #e0e6ee;border-radius:13px;box-shadow:0 2px 4px rgb(32 53 85 / 4%);padding:22px;cursor:pointer;overflow:auto}
.instance-card:hover{border-color:#92b6ff}
.instance-card:focus-visible{outline:2px solid var(--blue);outline-offset:2px}
.card-top{display:flex;align-items:center;gap:10px}
.card-db{display:grid;place-items:center;border-radius:10px;background:#eff4fc;color:#4070bc;width:35px;height:35px;flex:none}
.card-name{font-weight:600}
.card-status{display:inline-flex;align-items:center;gap:8px;font-size:14px;color:var(--tone);white-space:nowrap;margin-left:auto}
.card-status:before{content:"";width:8px;height:8px;border-radius:50%;background:currentColor}
.card-chart{height:85px;margin:16px 0;display:grid;place-items:center;color:var(--muted)}
.card-chart svg{width:100%;height:85px;display:block}
.card-metrics{display:flex;justify-content:space-between;gap:8px;margin:0}
.card-metrics dt{font-size:14px;color:var(--muted);white-space:nowrap}
.card-metrics dd{margin:3px 0 0;font-size:19px;font-weight:600}
.card-metrics dd.hot{color:#d46116}
.empty-panel{padding:50px;text-align:center;color:var(--muted)}
.detail-tabs-bar{margin:24px 0 16px;min-height:42px;display:flex;align-items:center;flex-wrap:wrap}
.secondary-entry{display:flex;align-items:center;gap:14px;flex-wrap:wrap;margin-top:14px;color:var(--muted);font-size:14px}
.secondary-entry a{color:var(--blue);text-decoration:none}
@media(max-width:1180px){.instance-card{padding:16px}.card-metrics dt{font-size:13px}}
@media(max-width:1120px){.instance-grid{grid-template-columns:repeat(2,1fr)}}
@media(max-width:780px){.instance-grid{grid-template-columns:1fr}.home-search{margin-left:0}.home-search input{width:130px}.home-tabs{width:100%;gap:20px}}
.patrol-page {
  padding-top: 24px;
}

.patrol-heading {
  align-items: flex-start;
}

.patrol-subtitle {
  margin-top: 7px;
  color: var(--muted);
  font-size: 12px;
}

.heading-actions {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  justify-content: flex-end;
  gap: 10px 14px;
}

.patrol-toolbar {
  display: grid;
  grid-template-columns: minmax(220px, 340px) minmax(0, 1fr);
  gap: 12px;
  align-items: center;
  margin-top: 20px;
  padding: 12px;
  border: 1px solid var(--line);
  border-radius: 8px;
  background: var(--surface);
}

.patrol-search {
  min-width: 0;
  min-height: 38px;
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 0 10px;
  border: 1px solid var(--line-strong);
  border-radius: 6px;
  background: var(--canvas-deep);
  color: var(--muted);
}

.patrol-search:focus-within {
  border-color: var(--blue);
}

.patrol-search input {
  min-width: 0;
  flex: 1;
  border: 0;
  outline: 0;
  background: transparent;
  color: var(--ink);
  font-size: 13px;
}

.patrol-search input::-webkit-search-cancel-button {
  display: none;
}

.search-clear {
  width: 26px;
  height: 26px;
  display: inline-grid;
  place-items: center;
  flex: none;
  border: 0;
  border-radius: 4px;
  background: transparent;
  color: var(--muted);
  cursor: pointer;
}

.search-clear:hover {
  background: var(--surface-muted);
  color: var(--ink);
}

.patrol-filters {
  min-width: 0;
  display: flex;
  flex-wrap: wrap;
  justify-content: flex-end;
  gap: 7px;
}

.patrol-filter {
  min-height: 32px;
  max-width: 100%;
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 4px 9px;
  border: 1px solid transparent;
  border-radius: 6px;
  background: transparent;
  color: var(--muted);
  cursor: pointer;
  font-size: 12px;
  overflow-wrap: anywhere;
}

.patrol-filter:hover {
  color: var(--ink);
}

.patrol-filter.is-active {
  border-color: var(--line-strong);
  background: var(--surface-muted);
  color: var(--ink);
}

.patrol-filter strong {
  color: var(--ink-soft);
  font-family: var(--mono);
  font-size: 11px;
  font-weight: 600;
}

.status-dot {
  width: 7px;
  height: 7px;
  flex: none;
  border-radius: 50%;
  background: var(--muted);
}

.status-dot-abnormal {
  background: var(--red);
}

.status-dot-normal {
  background: var(--teal);
}

.status-dot-offline {
  background: #8da0b9;
}

.status-dot-recovered {
  background: #66b8ff;
}

.status-dot-never_sampled {
  background: #64758b;
}

.patrol-layout {
  display: grid;
  grid-template-columns: minmax(0, 1fr) minmax(340px, 430px);
  gap: 20px;
  align-items: start;
  margin-top: 16px;
}

.fleet-surface {
  min-width: 0;
}

.surface-totals {
  flex-wrap: wrap;
  justify-content: flex-end;
  gap: 7px 16px;
}

.total-abnormal strong {
  color: #ff9a9a;
}

.instance-matrix {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(250px, 1fr));
  gap: 1px;
  background: var(--line);
}

.matrix-cell {
  min-width: 0;
  min-height: 210px;
  display: grid;
  align-content: start;
  gap: 10px;
  padding: 16px;
  border: 0;
  border-left: 3px solid transparent;
  background: var(--surface);
  color: var(--ink);
  text-align: left;
  cursor: pointer;
  overflow-wrap: anywhere;
  transition:
    background-color 140ms ease,
    box-shadow 140ms ease;
}

.matrix-cell:hover {
  background: var(--surface-raised);
}

.matrix-cell.is-selected {
  background: var(--surface-raised);
  box-shadow: inset 0 0 0 1px #4f7fdf;
}

.matrix-cell.status-abnormal {
  border-left-color: var(--red);
  background:
    linear-gradient(90deg, rgb(240 123 123 / 8%), transparent 42%),
    var(--surface);
}

.matrix-cell.status-offline {
  border-left-color: #8da0b9;
}

.matrix-cell.status-stale {
  border-left-color: var(--amber);
}

.matrix-cell.status-recovered {
  border-left-color: #66b8ff;
}

.matrix-cell.status-never_sampled {
  border-left-color: #64758b;
}

.cell-heading {
  min-width: 0;
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 10px;
}

.cell-title {
  min-width: 0;
  display: grid;
  gap: 2px;
}

.cell-title strong {
  font-size: 14px;
  font-weight: 640;
  line-height: 1.35;
  overflow-wrap: anywhere;
}

.cell-title span {
  color: var(--muted);
  font-family: var(--mono);
  font-size: 11px;
  overflow-wrap: anywhere;
}

.status-badge {
  flex: none;
  display: inline-flex;
  align-items: center;
  gap: 5px;
  min-height: 23px;
  padding: 1px 7px;
  border: 1px solid var(--line-strong);
  border-radius: 5px;
  background: var(--canvas-deep);
  color: var(--ink-soft);
  font-size: 11px;
  font-weight: 650;
  white-space: nowrap;
}

.status-badge-abnormal {
  border-color: rgb(240 123 123 / 46%);
  background: rgb(240 123 123 / 12%);
  color: #ffaaaa;
}

.status-badge-normal {
  border-color: rgb(70 207 179 / 42%);
  background: rgb(70 207 179 / 9%);
  color: var(--teal);
}

.status-badge-offline {
  border-color: #455970;
  color: #a9b9cd;
}

.status-badge-stale {
  border-color: rgb(227 163 93 / 45%);
  background: rgb(227 163 93 / 9%);
  color: var(--amber);
}

.status-badge-recovered {
  border-color: rgb(116 163 255 / 45%);
  background: rgb(116 163 255 / 9%);
  color: var(--blue);
}

.status-badge-never_sampled {
  color: var(--muted);
}

.cell-reason {
  color: var(--ink-soft);
  font-size: 12px;
  overflow-wrap: anywhere;
}

.matrix-cell.status-abnormal .cell-reason {
  color: #ffb5b5;
  font-weight: 600;
}

.cell-fields {
  min-width: 0;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 5px 12px;
  color: var(--muted);
  font-size: 11px;
}

.cell-fields strong {
  color: var(--ink-soft);
  font-family: var(--mono);
  font-weight: 550;
}

.cell-gap {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  color: var(--amber);
}

.cell-trend {
  min-width: 0;
  display: grid;
  grid-template-columns: minmax(0, 1fr) auto;
  gap: 10px;
  align-items: end;
  padding-top: 10px;
  border-top: 1px solid var(--line);
}

.cell-spark {
  min-width: 0;
  height: 34px;
  display: flex;
  align-items: center;
  color: var(--muted);
}

.cell-spark svg {
  width: 100%;
  height: 30px;
  display: block;
  overflow: visible;
}

.cell-spark span {
  font-size: 11px;
  overflow-wrap: anywhere;
}

.spark-status-abnormal {
  color: #ff8d8d;
}

.spark-status-normal {
  color: var(--teal);
}

.spark-status-offline {
  color: #8da0b9;
}

.spark-status-stale {
  color: var(--amber);
}

.spark-status-recovered {
  color: var(--blue);
}

.spark-status-never_sampled {
  color: #64758b;
}

.cell-metric {
  display: grid;
  justify-items: end;
  gap: 1px;
  text-align: right;
}

.cell-metric strong {
  color: var(--ink);
  font-family: var(--mono);
  font-size: 16px;
  font-weight: 620;
}

.cell-metric span {
  color: var(--muted);
  font-size: 10px;
  white-space: nowrap;
}

.cell-foot {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  gap: 4px 10px;
  color: var(--muted);
  font-size: 10px;
}

.detail-panel {
  position: sticky;
  top: 14px;
  max-height: calc(100vh - 28px);
  overflow-y: auto;
  padding-bottom: 0;
}

.detail-empty {
  min-height: 320px;
  display: grid;
  place-content: center;
  justify-items: center;
  gap: 8px;
  padding: 28px;
  color: var(--muted);
  text-align: center;
}

.detail-empty h2 {
  color: var(--ink);
  font-size: 16px;
  font-weight: 620;
}

.detail-empty p {
  max-width: 260px;
  font-size: 12px;
}

.detail-header {
  display: grid;
  gap: 7px;
  padding: 18px 20px 16px;
  border-bottom: 1px solid var(--line);
}

.detail-title-line {
  display: flex;
  align-items: flex-start;
  flex-wrap: wrap;
  gap: 8px;
  margin-top: 5px;
}

.detail-title-line h2 {
  min-width: 0;
  font-size: 18px;
  font-weight: 650;
  line-height: 1.3;
  overflow-wrap: anywhere;
}

.detail-meta {
  color: var(--muted);
  font-size: 12px;
  overflow-wrap: anywhere;
}

.detail-meta code {
  color: var(--ink-soft);
  font-family: var(--mono);
}

.detail-reason {
  color: var(--ink-soft);
  font-size: 12px;
  overflow-wrap: anywhere;
}

.detail-body {
  display: grid;
}

.detail-section {
  display: grid;
  gap: 11px;
  padding: 16px 20px;
  border-bottom: 1px solid var(--line);
}

.detail-section-heading {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 10px;
}

.detail-section-heading h3 {
  margin: 0;
  font-size: 13px;
  font-weight: 640;
}

.detail-section-heading > span {
  color: var(--muted);
  font-size: 11px;
  text-align: right;
  overflow-wrap: anywhere;
}

.sampling-badge {
  padding: 1px 6px;
  border: 1px solid var(--line-strong);
  border-radius: 4px;
  white-space: nowrap;
}

.sampling-ok {
  color: var(--teal);
}

.sampling-partial,
.sampling-degraded {
  color: var(--amber);
}

.detail-times {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 8px;
  margin: 0;
}

.detail-times > div {
  min-width: 0;
  padding-top: 7px;
  border-top: 1px solid var(--line);
}

.detail-times dt {
  color: var(--muted);
  font-size: 10px;
}

.detail-times dd {
  margin: 3px 0 0;
  color: var(--ink-soft);
  font-family: var(--mono);
  font-size: 10px;
  line-height: 1.45;
  overflow-wrap: anywhere;
}

.quality-line {
  color: var(--muted);
  font-size: 11px;
  overflow-wrap: anywhere;
}

.gap-summary {
  display: grid;
  gap: 3px;
  padding: 9px 10px;
  border-left: 2px solid var(--line-strong);
  background: var(--canvas-deep);
  font-size: 11px;
}

.gap-summary.has-gap {
  border-left-color: var(--amber);
  background: rgb(227 163 93 / 8%);
}

.gap-summary strong {
  color: var(--ink-soft);
  font-weight: 600;
}

.gap-summary.has-gap strong {
  color: var(--amber);
}

.gap-summary p {
  color: var(--muted);
  line-height: 1.45;
  overflow-wrap: anywhere;
}

.cpu-summary {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 9px;
  margin: 0;
}

.cpu-summary > div {
  min-width: 0;
  padding-top: 7px;
  border-top: 1px solid var(--line);
}

.cpu-summary dt {
  color: var(--muted);
  font-size: 10px;
}

.cpu-summary dd {
  margin: 3px 0 0;
  color: var(--ink);
  font-family: var(--mono);
  font-size: 12px;
  overflow-wrap: anywhere;
}

.trend-chart {
  width: 100%;
  min-height: 104px;
  padding: 4px 0;
  border-top: 1px solid var(--line);
  border-bottom: 1px solid var(--line);
}

.trend-chart svg {
  width: 100%;
  height: 104px;
  display: block;
}

.chart-grid-line {
  stroke: var(--line);
  stroke-width: 1;
  stroke-dasharray: 4 4;
  vector-effect: non-scaling-stroke;
}

.trend-empty {
  min-height: 96px;
  display: grid;
  place-items: center;
  color: var(--muted);
  font-size: 11px;
  text-align: center;
}

.trend-note {
  color: var(--muted);
  font-size: 10px;
  line-height: 1.45;
}

.secondary-trends {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 10px;
}

.secondary-trends article {
  min-width: 0;
  display: grid;
  gap: 6px;
  padding: 9px 10px;
  border: 1px solid var(--line);
  border-radius: 6px;
  background: var(--canvas-deep);
}

.secondary-trends header {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 8px;
}

.secondary-trends header span {
  color: var(--muted);
  font-size: 10px;
}

.secondary-trends header strong {
  color: var(--ink-soft);
  font-family: var(--mono);
  font-size: 11px;
  font-weight: 600;
  white-space: nowrap;
}

.mini-trend {
  min-width: 0;
  height: 32px;
  display: flex;
  align-items: center;
  color: var(--blue);
}

.mini-trend svg {
  width: 100%;
  height: 32px;
  display: block;
  overflow: visible;
}

.mini-trend span {
  color: var(--muted);
  font-size: 10px;
}

.active-execution-note {
  color: var(--muted);
  font-size: 11px;
}

.event-card {
  display: grid;
  gap: 8px;
  padding: 11px 12px;
  border: 1px solid var(--line);
  border-left: 2px solid var(--amber);
  border-radius: 6px;
  background: var(--canvas-deep);
}

.event-card-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 10px;
}

.event-card-head strong {
  color: var(--ink);
  font-size: 13px;
  font-weight: 620;
  overflow-wrap: anywhere;
}

.event-card p {
  color: var(--muted);
  font-size: 11px;
  line-height: 1.45;
  overflow-wrap: anywhere;
}

.event-card code {
  color: var(--ink-soft);
  font-family: var(--mono);
}

.event-state {
  flex: none;
  padding: 1px 6px;
  border: 1px solid var(--line-strong);
  border-radius: 4px;
  font-size: 10px;
  font-weight: 650;
  white-space: nowrap;
}

.state-active {
  border-color: rgb(227 163 93 / 52%);
  color: #ffc37e;
}

.state-recovered {
  border-color: rgb(70 207 179 / 44%);
  color: var(--teal);
}

.state-unconfirmed {
  border-color: rgb(227 163 93 / 44%);
  color: #f0bd80;
}

.event-entry-link {
  width: fit-content;
  display: inline-flex;
  align-items: center;
  gap: 6px;
  color: var(--blue);
  font-size: 12px;
  font-weight: 600;
  text-decoration: none;
}

.event-entry-link:hover {
  text-decoration: underline;
}

.detail-empty-inline {
  display: flex;
  align-items: flex-start;
  gap: 9px;
  padding: 10px 0;
  color: var(--muted);
}

.detail-empty-inline strong {
  display: block;
  color: var(--ink-soft);
  font-size: 12px;
  font-weight: 600;
}

.detail-empty-inline p {
  margin-top: 2px;
  font-size: 11px;
  line-height: 1.45;
}

.active-statements-entry {
  width: 100%;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 10px 12px;
  border: 1px solid var(--line-strong);
  border-radius: 6px;
  background: var(--surface-raised);
  color: var(--ink-soft);
  cursor: pointer;
  text-align: left;
}

.active-statements-entry:hover {
  border-color: #42628c;
  color: var(--ink);
}

.entry-main {
  min-width: 0;
  display: flex;
  align-items: center;
  gap: 9px;
}

.entry-main > span {
  min-width: 0;
  display: grid;
  gap: 1px;
}

.entry-main strong {
  font-size: 12px;
  font-weight: 620;
}

.entry-main small {
  color: var(--muted);
  font-size: 10px;
}

.entry-action {
  flex: none;
  color: var(--blue);
  font-size: 11px;
  font-weight: 600;
}

.budget-summary {
  display: grid;
  gap: 5px;
  padding: 10px 11px;
  border: 1px solid var(--line);
  border-radius: 6px;
  background: var(--canvas-deep);
}

.budget-summary > div {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  color: var(--muted);
  font-size: 11px;
}

.budget-summary strong {
  font-size: 12px;
}

.budget-summary p {
  color: var(--muted);
  font-size: 11px;
  line-height: 1.45;
  overflow-wrap: anywhere;
}

.budget-summary .access-warning {
  color: var(--amber);
}

.budget-normal {
  color: var(--teal);
}

.budget-downshifted {
  color: var(--amber);
}

.budget-stopped {
  color: #ffaaaa;
}

.detail-section .capability-list {
  margin-top: 0;
}

.detail-section .access-note {
  color: var(--muted);
  font-size: 11px;
  line-height: 1.5;
  overflow-wrap: anywhere;
}

.detail-footer {
  display: flex;
  flex-wrap: wrap;
  gap: 7px 13px;
  padding: 12px 20px 15px;
  color: var(--muted);
  font-size: 10px;
}

.detail-footer span {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  overflow-wrap: anywhere;
}

@media (max-width: 1080px) {
  .patrol-layout {
    grid-template-columns: minmax(0, 1fr) 360px;
  }

  .surface-totals {
    max-width: 330px;
  }
}

@media (max-width: 980px) {
  .patrol-layout {
    grid-template-columns: minmax(0, 1fr);
  }

  .detail-panel {
    position: static;
    max-height: none;
    overflow: visible;
  }
}

@media (max-width: 760px) {
  .patrol-toolbar {
    grid-template-columns: minmax(0, 1fr);
  }

  .patrol-filters {
    justify-content: flex-start;
  }

  .patrol-heading {
    align-items: flex-start;
    flex-direction: column;
    gap: 10px;
  }

  .heading-actions {
    width: 100%;
    justify-content: space-between;
  }

  .instance-matrix {
    grid-template-columns: minmax(0, 1fr);
  }

  .matrix-cell {
    min-height: 0;
  }

  .detail-times {
    grid-template-columns: minmax(0, 1fr);
  }

  .cpu-summary {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

@media (max-width: 520px) {
  .patrol-toolbar {
    padding: 10px;
  }

  .surface-header {
    align-items: flex-start;
  }

  .surface-totals {
    align-items: flex-end;
    flex-direction: column;
    gap: 2px;
  }

  .secondary-trends {
    grid-template-columns: minmax(0, 1fr);
  }

  .detail-header,
  .detail-section,
  .detail-footer {
    padding-right: 15px;
    padding-left: 15px;
  }
}
</style>
