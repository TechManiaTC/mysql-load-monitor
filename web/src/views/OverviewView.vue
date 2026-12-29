<script setup>
import { computed, nextTick, onMounted, ref, watch } from "vue";
import {
  Activity,
  CheckCircle2,
  CircleAlert,
  Clock3,
  Cpu,
  Database,
  Gauge,
  History,
  LayoutGrid,
  LogOut,
  RefreshCw,
  Search,
  ServerOff,
  ShieldCheck,
  UserRound,
  X,
} from "@lucide/vue";
import ActiveStatementsPanel from "../components/ActiveStatementsPanel.vue";
import ApplicationPoolPanel from "../components/ApplicationPoolPanel.vue";
import { getInstanceActive, getOverview, getSession, logout } from "../api";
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
}

function ensureSelection() {
  if (!overview.value) {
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
  loading.value = true;
  loadError.value = "";
  try {
    const [sessionDocument, overviewDocument] = await Promise.all([
      getSession(),
      getOverview(),
    ]);
    session.value = sessionDocument;
    overview.value = overviewDocument;
    ensureSelection();
  } catch (error) {
    if (error.status === 401) {
      returnToLogin();
      return;
    }
    loadError.value = "无法读取观测状态，请重试";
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

async function loadActiveStatements() {
  if (!activeInstance.value?.instance_id) {
    return;
  }
  const requestedInstanceId = activeInstance.value.instance_id;
  activeLoading.value = true;
  activeError.value = "";
  try {
    const document = await getInstanceActive(requestedInstanceId);
    if (activeInstance.value?.instance_id === requestedInstanceId) {
      activeDocument.value = document;
    }
  } catch (error) {
    if (error.status === 401) {
      returnToLogin();
      return;
    }
    if (activeInstance.value?.instance_id === requestedInstanceId) {
      activeError.value =
        error.status === 404
          ? "实例不存在或当前不可读取"
          : "无法读取活跃语句，请重试";
    }
  } finally {
    if (activeInstance.value?.instance_id === requestedInstanceId) {
      activeLoading.value = false;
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
  if (window.innerWidth <= 980) {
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

onMounted(loadOverview);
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
      <header class="page-heading patrol-heading">
        <div>
          <p class="section-label">
            <Activity :size="14" aria-hidden="true" />
            值班巡检
          </p>
          <h1>实例总览</h1>
          <p class="patrol-subtitle">
            最近 15 分钟 CPU、目标库可见工作率与活跃状态
          </p>
        </div>
        <div class="heading-actions">
          <p class="page-timestamp">
            <Clock3 :size="15" aria-hidden="true" />
            最近读取
            <time>{{ generatedAt }}</time>
          </p>
          <button
            class="secondary-button"
            type="button"
            :disabled="loading"
            @click="loadOverview"
          >
            <RefreshCw
              :class="{ spin: loading }"
              :size="15"
              aria-hidden="true"
            />
            刷新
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
        <section class="patrol-toolbar" aria-label="实例筛选">
          <label class="patrol-search">
            <Search :size="17" aria-hidden="true" />
            <input
              v-model="query"
              type="search"
              aria-label="搜索学校别名或实例编号"
              placeholder="搜索学校别名或实例编号"
              autocomplete="off"
            />
            <button
              v-if="query"
              class="search-clear"
              type="button"
              aria-label="清空搜索"
              title="清空搜索"
              @click="query = ''"
            >
              <X :size="15" aria-hidden="true" />
            </button>
          </label>

          <div class="patrol-filters" role="group" aria-label="实例状态">
            <button
              v-for="filter in STATUS_FILTERS"
              :key="filter.key"
              class="patrol-filter"
              :class="{ 'is-active': statusFilter === filter.key }"
              type="button"
              :aria-pressed="statusFilter === filter.key"
              @click="statusFilter = filter.key"
            >
              <i
                v-if="filter.key !== 'all'"
                :class="`status-dot status-dot-${filter.key}`"
                aria-hidden="true"
              ></i>
              <span>{{ filter.label }}</span>
              <strong>{{ filterCounts[filter.key] }}</strong>
            </button>
          </div>
        </section>

        <div class="patrol-layout">
          <section class="fleet-surface" aria-labelledby="fleet-title">
            <header class="surface-header">
              <div>
                <p class="section-label">FLEET</p>
                <h2 id="fleet-title">实例矩阵</h2>
              </div>
              <div class="surface-totals" aria-label="当前统计">
                <span><strong>{{ instanceCount }}</strong> 实例</span>
                <span class="total-abnormal">
                  <strong>{{ summaryAbnormal }}</strong> 异常
                </span>
                <span><strong>{{ summaryOffline }}</strong> 失联/旧数据</span>
                <span><strong>{{ activeEventCount }}</strong> 活跃事件</span>
              </div>
            </header>

            <div v-if="instances.length === 0" class="empty-fleet">
              <span class="empty-glyph" aria-hidden="true">
                <ServerOff :size="28" :stroke-width="1.75" />
              </span>
              <h2>暂无实例</h2>
              <p>等待采集端首次上报。</p>
              <div class="signal-baseline" aria-hidden="true">
                <span></span>
              </div>
            </div>

            <div v-else-if="visibleInstances.length === 0" class="empty-fleet">
              <span class="empty-glyph" aria-hidden="true">
                <Search :size="26" :stroke-width="1.75" />
              </span>
              <h2>无匹配实例</h2>
              <p>当前搜索和状态筛选下没有实例。</p>
              <button
                class="secondary-button"
                type="button"
                @click="clearFilters"
              >
                清除筛选
              </button>
            </div>

            <div
              v-else
              class="instance-matrix"
              role="list"
              aria-label="已注册实例"
            >
              <button
                v-for="instance in visibleInstances"
                :key="instance.instance_id"
                class="matrix-cell"
                :class="[
                  `status-${instance.status}`,
                  {
                    'is-selected':
                      selectedInstanceId === instance.instance_id,
                  },
                ]"
                type="button"
                role="listitem"
                :aria-pressed="
                  selectedInstanceId === instance.instance_id
                "
                :aria-label="`${instance.alias}，编号 ${instance.instance_number}，${statusLabel(instance.status)}`"
                @click="selectInstance(instance)"
              >
                <span class="cell-heading">
                  <span class="cell-title">
                    <strong>{{ instance.alias }}</strong>
                    <span>编号 {{ instance.instance_number }}</span>
                  </span>
                  <span
                    class="status-badge"
                    :class="`status-badge-${instance.status}`"
                  >
                    <component
                      :is="statusIcon(instance.status)"
                      :size="13"
                      aria-hidden="true"
                    />
                    {{ statusLabel(instance.status) }}
                  </span>
                </span>

                <span class="cell-reason">
                  {{ statusReasonText(instance) }}
                </span>

                <span class="cell-fields">
                  <span>
                    目标库
                    <strong>{{ instance.target_database || "—" }}</strong>
                  </span>
                  <span v-if="gapCount(instance) > 0" class="cell-gap">
                    <CircleAlert :size="12" aria-hidden="true" />
                    缺口 {{ gapCount(instance) }}
                  </span>
                  <span v-else>无采样缺口</span>
                </span>

                <span class="cell-trend">
                  <span
                    class="cell-spark"
                    :class="`spark-status-${instance.status}`"
                  >
                    <svg
                      v-if="cpuSparkPlot(instance, 112, 30, 3).hasData"
                      viewBox="0 0 112 30"
                      preserveAspectRatio="none"
                      aria-hidden="true"
                    >
                      <g
                        v-for="(segment, segmentIndex) in cpuSparkPlot(instance, 112, 30, 3).segments"
                        :key="segmentIndex"
                      >
                        <polyline
                          v-if="segment.dots.length > 1"
                          :points="segment.points"
                          fill="none"
                          stroke="currentColor"
                          stroke-width="1.8"
                          stroke-linejoin="round"
                          vector-effect="non-scaling-stroke"
                        />
                        <circle
                          v-for="(dot, dotIndex) in segment.dots"
                          :key="dotIndex"
                          :cx="dot.x"
                          :cy="dot.y"
                          r="1.5"
                          fill="currentColor"
                        />
                      </g>
                    </svg>
                    <span v-else>暂无 CPU 趋势</span>
                  </span>
                  <span class="cell-metric">
                    <strong>
                      {{ formatPercent(latestCPU(instance)?.mysql_utilization) }}
                    </strong>
                    <span>
                      {{ formatCores(latestCPU(instance)?.mysql_cores) }}
                    </span>
                  </span>
                </span>

                <span class="cell-foot">
                  <span>最后采集 {{ formatShortTime(instance.last_collected_at) }}</span>
                  <span>
                    {{ samplingStatusLabel(instance.sampling_quality?.status) }}
                  </span>
                </span>
              </button>
            </div>
          </section>

          <aside
            ref="detailPanel"
            class="status-panel instance-detail"
            aria-labelledby="instance-detail-title"
          >
            <div v-if="!selectedInstance" class="detail-empty">
              <ServerOff :size="25" aria-hidden="true" />
              <h2>无匹配实例</h2>
              <p>当前搜索和状态筛选下没有可显示的实例。</p>
            </div>

            <template v-else>
              <header class="detail-header">
                <div>
                  <p class="section-label">
                    <Database :size="14" aria-hidden="true" />
                    实例详情
                  </p>
                  <div class="detail-title-line">
                    <h2 id="instance-detail-title">
                      {{ selectedInstance.alias }}
                    </h2>
                    <span
                      class="status-badge"
                      :class="`status-badge-${selectedInstance.status}`"
                    >
                      <component
                        :is="statusIcon(selectedInstance.status)"
                        :size="13"
                        aria-hidden="true"
                      />
                      {{ statusLabel(selectedInstance.status) }}
                    </span>
                  </div>
                  <p class="detail-meta">
                    编号 {{ selectedInstance.instance_number }} · 目标库
                    <code>{{ selectedInstance.target_database || "—" }}</code>
                  </p>
                  <p class="detail-reason">
                    {{ statusReasonText(selectedInstance) }}
                  </p>
                </div>
              </header>

              <div class="detail-body">
                <section class="detail-section">
                  <header class="detail-section-heading">
                    <h3>采集与质量</h3>
                    <span
                      class="sampling-badge"
                      :class="`sampling-${selectedInstance.sampling_quality?.status}`"
                    >
                      {{
                        samplingStatusLabel(
                          selectedInstance.sampling_quality?.status,
                        )
                      }}
                    </span>
                  </header>
                  <dl class="detail-times">
                    <div>
                      <dt>最后采集</dt>
                      <dd>
                        <time
                          v-if="selectedInstance.last_collected_at"
                          :datetime="selectedInstance.last_collected_at"
                        >
                          {{ formatDateTime(selectedInstance.last_collected_at) }}
                        </time>
                        <span v-else>尚未上报</span>
                      </dd>
                    </div>
                    <div>
                      <dt>最后接收</dt>
                      <dd>
                        <time
                          v-if="selectedInstance.last_received_at"
                          :datetime="selectedInstance.last_received_at"
                        >
                          {{ formatDateTime(selectedInstance.last_received_at) }}
                        </time>
                        <span v-else>尚未上报</span>
                      </dd>
                    </div>
                    <div>
                      <dt>最后安全观察</dt>
                      <dd>
                        <time
                          v-if="selectedInstance.last_observation_at"
                          :datetime="selectedInstance.last_observation_at"
                        >
                          {{
                            formatDateTime(
                              selectedInstance.last_observation_at,
                            )
                          }}
                        </time>
                        <span v-else>尚无安全观察</span>
                      </dd>
                    </div>
                  </dl>
                  <p class="quality-line">
                    采样质量：{{ samplingFlagsText(selectedInstance) }}
                  </p>
                  <div
                    class="gap-summary"
                    :class="{ 'has-gap': gapCount(selectedInstance) > 0 }"
                  >
                    <strong v-if="gapCount(selectedInstance) > 0">
                      最近 15 分钟 {{ gapCount(selectedInstance) }} 次缺口
                    </strong>
                    <strong v-else>最近 15 分钟无采样缺口</strong>
                    <p v-if="lastGap(selectedInstance)">
                      最近缺口
                      {{ formatDateTime(lastGap(selectedInstance).to) }}
                      · {{ lastGapReasonText(selectedInstance) }}
                    </p>
                  </div>
                </section>

                <section class="detail-section">
                  <header class="detail-section-heading">
                    <h3>最近 15 分钟趋势</h3>
                    <span>Server 已计算</span>
                  </header>

                  <dl class="cpu-summary">
                    <div>
                      <dt>CPU 使用率</dt>
                      <dd>
                        {{
                          formatPercent(
                            latestCPU(selectedInstance)?.mysql_utilization,
                          )
                        }}
                      </dd>
                    </div>
                    <div>
                      <dt>mysqld 实际核数</dt>
                      <dd>
                        {{
                          formatCores(
                            latestCPU(selectedInstance)?.mysql_cores,
                          )
                        }}
                      </dd>
                    </div>
                    <div>
                      <dt>可用容量</dt>
                      <dd>
                        {{
                          formatCores(
                            latestCPU(selectedInstance)?.effective_cores,
                          )
                        }}
                      </dd>
                    </div>
                    <div>
                      <dt>逻辑核数</dt>
                      <dd>
                        {{
                          formatInteger(
                            latestCPU(selectedInstance)?.logical_cpus,
                          )
                        }}
                      </dd>
                    </div>
                  </dl>

                  <div
                    class="trend-chart"
                    :class="`spark-status-${selectedInstance.status}`"
                  >
                    <svg
                      v-if="cpuPlot(selectedInstance, 320, 104, 12).hasData"
                      viewBox="0 0 320 104"
                      preserveAspectRatio="none"
                      role="img"
                      aria-label="最近 15 分钟 CPU 使用率趋势"
                    >
                      <line
                        v-for="lineY in [12, 39, 65, 92]"
                        :key="lineY"
                        x1="12"
                        :y1="lineY"
                        x2="308"
                        :y2="lineY"
                        class="chart-grid-line"
                      />
                      <g
                        v-for="(segment, segmentIndex) in cpuPlot(selectedInstance, 320, 104, 12).segments"
                        :key="segmentIndex"
                      >
                        <polyline
                          v-if="segment.dots.length > 1"
                          :points="segment.points"
                          fill="none"
                          stroke="currentColor"
                          stroke-width="2"
                          stroke-linejoin="round"
                          stroke-linecap="round"
                          vector-effect="non-scaling-stroke"
                        />
                        <circle
                          v-for="(dot, dotIndex) in segment.dots"
                          :key="dotIndex"
                          :cx="dot.x"
                          :cy="dot.y"
                          r="2.2"
                          fill="currentColor"
                        />
                      </g>
                    </svg>
                    <div v-else class="trend-empty">
                      样本不足，暂无可计算的 CPU 区间
                    </div>
                  </div>
                  <p class="trend-note">
                    CPU 样本
                    {{ selectedInstance.trend?.cpu?.length || 0 }} 个 · 容量
                    {{
                      latestCPU(selectedInstance)?.capacity_trusted
                        ? "可信"
                        : "未知"
                    }}
                  </p>

                  <div class="secondary-trends">
                    <article>
                      <header>
                        <span>目标库可见完成率</span>
                        <strong>
                          {{
                            formatRate(
                              latestWorkload(selectedInstance)
                                ?.completions_per_second,
                            )
                          }}
                        </strong>
                      </header>
                      <div class="mini-trend">
                        <svg
                          v-if="
                            workloadPlot(selectedInstance, 120, 32, 3)
                              .hasData
                          "
                          viewBox="0 0 120 32"
                          preserveAspectRatio="none"
                          aria-hidden="true"
                        >
                          <g
                            v-for="(segment, segmentIndex) in workloadPlot(selectedInstance, 120, 32, 3).segments"
                            :key="segmentIndex"
                          >
                            <polyline
                              v-if="segment.dots.length > 1"
                              :points="segment.points"
                              fill="none"
                              stroke="currentColor"
                              stroke-width="1.7"
                              vector-effect="non-scaling-stroke"
                            />
                            <circle
                              v-for="(dot, dotIndex) in segment.dots"
                              :key="dotIndex"
                              :cx="dot.x"
                              :cy="dot.y"
                              r="1.4"
                              fill="currentColor"
                            />
                          </g>
                        </svg>
                        <span v-else>暂无目标库摘要趋势</span>
                      </div>
                    </article>

                    <article>
                      <header>
                        <span>活跃线程 / 行锁等待</span>
                        <strong>
                          {{
                            formatInteger(
                              latestActivity(selectedInstance)?.threads_running,
                            )
                          }}
                          /
                          {{
                            formatInteger(
                              latestActivity(selectedInstance)?.row_lock_waits,
                            )
                          }}
                        </strong>
                      </header>
                      <div class="mini-trend">
                        <svg
                          v-if="
                            activityPlot(selectedInstance, 120, 32, 3)
                              .hasData
                          "
                          viewBox="0 0 120 32"
                          preserveAspectRatio="none"
                          aria-hidden="true"
                        >
                          <g
                            v-for="(segment, segmentIndex) in activityPlot(selectedInstance, 120, 32, 3).segments"
                            :key="segmentIndex"
                          >
                            <polyline
                              v-if="segment.dots.length > 1"
                              :points="segment.points"
                              fill="none"
                              stroke="currentColor"
                              stroke-width="1.7"
                              vector-effect="non-scaling-stroke"
                            />
                            <circle
                              v-for="(dot, dotIndex) in segment.dots"
                              :key="dotIndex"
                              :cx="dot.x"
                              :cy="dot.y"
                              r="1.4"
                              fill="currentColor"
                            />
                          </g>
                        </svg>
                        <span v-else>暂无活跃状态趋势</span>
                      </div>
                    </article>
                  </div>
                  <p
                    v-if="
                      latestActiveExecutions(selectedInstance)
                        ?.active_executions !== undefined
                    "
                    class="active-execution-note"
                  >
                    当前活跃执行
                    {{
                      formatInteger(
                        latestActiveExecutions(selectedInstance)
                          ?.active_executions,
                      )
                    }}
                    条
                  </p>
                  <p
                    v-if="
                      latestActivity(selectedInstance)?.threads_connected !== undefined ||
                      latestActivity(selectedInstance)?.io
                    "
                    class="active-execution-note"
                  >
                    连接
                    {{
                      formatInteger(
                        latestActivity(selectedInstance)?.threads_connected,
                      )
                    }}/{{ formatInteger(latestActivity(selectedInstance)?.max_connections) }}
                    · 利用率
                    {{
                      formatPercent(
                        latestActivity(selectedInstance)?.connection_utilization,
                      )
                    }}
                    · 新增拒绝
                    {{
                      formatInteger(
                        latestActivity(selectedInstance)?.connection_refusal_delta,
                      )
                    }}
                    · I/O
                    {{
                      ioObservationLabel(
                        latestActivity(selectedInstance)?.io?.state,
                      )
                    }}
                  </p>
                </section>

                <section class="detail-section">
                  <header class="detail-section-heading">
                    <h3>当前与最近事件</h3>
                    <span v-if="selectedEvent">{{ selectedEvent.label }}</span>
                  </header>
                  <div v-if="selectedEvent" class="event-card">
                    <div class="event-card-head">
                      <strong>
                        {{
                          selectedEvent.event
                            ? eventSymptomLabel(selectedEvent.event.symptom)
                            : "尚未确认的异常观察"
                        }}
                      </strong>
                      <span
                        class="event-state"
                        :class="selectedEvent.stateClass"
                      >
                        {{ selectedEvent.stateLabel }}
                      </span>
                    </div>
                    <p v-if="selectedEvent.event">
                      确认
                      {{ formatDateTime(selectedEvent.event.confirmed_at) }}
                      <template v-if="selectedEvent.event.recovered_at">
                        · 恢复
                        {{ formatDateTime(selectedEvent.event.recovered_at) }}
                      </template>
                    </p>
                    <p v-else>
                      观察编号
                      <code>{{ selectedEvent.hrefId }}</code>
                    </p>
                    <a class="event-entry-link" :href="selectedEventHref">
                      <Activity :size="14" aria-hidden="true" />
                      查看{{ selectedEvent.label }}诊断
                    </a>
                  </div>
                  <div v-else class="detail-empty-inline">
                    <History :size="20" aria-hidden="true" />
                    <div>
                      <strong>最近 24 小时无异常事件</strong>
                      <p>当前没有可进入诊断的事件或未确认现场。</p>
                    </div>
                  </div>

                  <button
                    class="active-statements-entry"
                    type="button"
                    :aria-label="`查看 ${selectedInstance.alias} 的活跃语句`"
                    @click="openActiveStatements(selectedInstance)"
                  >
                    <span class="entry-main">
                      <Activity :size="16" aria-hidden="true" />
                      <span>
                        <strong>活跃语句</strong>
                        <small>当前现场</small>
                      </span>
                    </span>
                    <span class="entry-action">打开</span>
                  </button>
                </section>

                <section class="detail-section">
                  <ApplicationPoolPanel
                    :application="
                      selectedInstance.current?.application || null
                    "
                  />
                </section>

                <section class="detail-section">
                  <header class="detail-section-heading">
                    <h3>能力与采集预算</h3>
                    <span>{{ capabilityHeadline(selectedInstance) }}</span>
                  </header>

                  <div class="budget-summary">
                    <div>
                      <span>采集预算</span>
                      <strong
                        :class="
                          selectedInstance.budget_state
                            ? `budget-${selectedInstance.budget_state.status}`
                            : ''
                        "
                      >
                        {{
                          budgetStatusLabel(selectedInstance.budget_state)
                        }}
                      </strong>
                    </div>
                    <template v-if="selectedInstance.budget_state">
                      <p>
                        采样档位
                        {{
                          budgetTierLabels[
                            selectedInstance.budget_state.sampling_tier
                          ] || selectedInstance.budget_state.sampling_tier
                        }}
                        · 保护阶段
                        {{
                          budgetProtectionLabels[
                            selectedInstance.budget_state.protection_stage
                          ] ||
                          selectedInstance.budget_state.protection_stage
                        }}
                      </p>
                      <p
                        v-if="stoppedTaskText(selectedInstance.budget_state)"
                        class="access-warning"
                      >
                        已停止：
                        {{ stoppedTaskText(selectedInstance.budget_state) }}
                      </p>
                      <p
                        v-if="budgetReasonText(selectedInstance.budget_state)"
                        class="access-note"
                      >
                        降级原因：
                        {{ budgetReasonText(selectedInstance.budget_state) }}
                      </p>
                      <p
                        v-else-if="
                          selectedInstance.budget_state.status === 'normal'
                        "
                        class="access-note"
                      >
                        当前未触发降频或停止。
                      </p>
                    </template>
                    <p v-else class="access-note">尚未上报预算状态。</p>
                  </div>

                  <ul
                    v-if="capabilityItems(selectedInstance).length > 0"
                    class="capability-list"
                  >
                    <li
                      v-for="item in capabilityItems(selectedInstance)"
                      :key="`${selectedInstance.instance_id}-${item.name}`"
                      class="capability-item"
                      :class="`status-${item.status}`"
                    >
                      <div class="capability-line">
                        <span>{{ capabilityName(item.name) }}</span>
                        <strong>{{ capabilityStatusLabel(item.status) }}</strong>
                      </div>
                      <p v-if="item.missing?.length">
                        缺少：{{ item.missing.map(missingLabel).join("、") }}
                      </p>
                      <p v-if="item.impact && item.impact !== 'none'">
                        影响：{{ impactLabel(item.impact) }}
                      </p>
                    </li>
                  </ul>
                  <p v-else class="access-note">
                    {{
                      selectedInstance.capability_summary
                        ? "当前批次只包含能力摘要，等待常驻采集上报明细。"
                        : "等待采集端完成能力自检。"
                    }}
                  </p>
                </section>
              </div>

              <footer class="detail-footer">
                <span>
                  <UserRound :size="14" aria-hidden="true" />
                  {{ session?.username || "—" }}
                </span>
                <span>会话有效至 {{ expiresAt }}</span>
                <span>
                  <ShieldCheck :size="14" aria-hidden="true" />
                  只读观测
                </span>
              </footer>
            </template>
          </aside>
        </div>
      </template>
    </main>

    <ActiveStatementsPanel
      v-if="activeInstance"
      id="active-statements-panel"
      :instance="activeInstance"
      :snapshot="activeDocument"
      :loading="activeLoading"
      :error="activeError"
      @retry="loadActiveStatements"
      @close="closeActiveStatements"
    />
  </div>
</template>

<style scoped>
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
