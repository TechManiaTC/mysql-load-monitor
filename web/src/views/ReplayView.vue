<script setup>
import { computed, onBeforeUnmount, onMounted, ref } from "vue";
import {
  Activity,
  ArrowLeft,
  CircleAlert,
  Clock3,
  Database,
  History,
  LayoutGrid,
  List,
  LogOut,
  Pause,
  Pin,
  Play,
  RefreshCw,
  Rewind,
  ShieldCheck,
  UserRound,
} from "@lucide/vue";

import ReplayTrackLane from "../components/ReplayTrackLane.vue";
import {
  getEvent,
  getEventWindow,
  getEvents,
  getSession,
  logout,
} from "../api";
import {
  PLAYBACK_SPEEDS,
  advancePlayback,
  buildKeyMoments,
  createPlaybackState,
  findPeakMoment,
  initialReplayTime,
  projectWindow,
  readReplayLocation,
  seekPlayback,
  selectSqlSample,
  setPlaybackSpeed,
  sqlSelectionKey,
  togglePlayback,
} from "../replay/model";
import {
  classifyEventFailure,
  isNoEventId,
  resolveEmptyEventState,
  resolveEventRecordFailure,
  resolveReplayWindowFailure,
} from "../eventState";
import {
  buildLoginUrl,
  buildNavigationUrl,
  changeNavigationInstance,
  logoutToLogin,
  navigateToLogin,
  parseNavigationUrl,
  replaceHistoryUrl,
  sanitizeNavigationUrl,
} from "../navigation";
import {
  formatClock,
  formatDateTime,
  formatMetric,
  gapReasonLabel,
  parseDetails,
  provenanceLabel,
  symptomLabel,
  templateText,
} from "../replay/presentation";
import {
  jointConclusionLabel,
  jointConfidenceLabel,
  jointEvidenceLabel,
  jointIntervalKindLabel,
  jointMarkerKindLabel,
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
  view: "replay",
  event: props.eventId,
});
const emptyState = computed(() =>
  isNoEventId(props.eventId)
    ? resolveEmptyEventState("replay", navigationContext.value.instance)
    : null,
);

const session = ref(null);
const detail = ref(null);
const windowDocument = ref(null);
const eventsDocument = ref(null);
const loading = ref(true);
const pageError = ref(null);
const sidebarError = ref("");
const logoutError = ref("");
const loggingOut = ref(false);
const playback = ref(null);
const selectedKey = ref(navigationContext.value.template || "");
const eventTab = ref("history");

let animationFrame = 0;
let lastFrameAt = null;
let urlTimer = null;

const eventDocument = computed(() => detail.value?.event || null);
const eventTitle = computed(() =>
  symptomLabel(eventDocument.value?.symptom),
);
const eventStateLabel = computed(() =>
  eventDocument.value?.state === "active" ? "当前事件" : "历史事件",
);
const eventStateClass = computed(() =>
  eventDocument.value?.state === "active"
    ? "state-active"
    : "state-recovered",
);
const instanceID = computed(
  () => eventDocument.value?.instance_id || "—",
);
const range = computed(() => playback.value?.range || null);
const cursorMs = computed(
  () => playback.value?.timeMs ?? range.value?.startMs ?? 0,
);
const cursorPercent = computed(() => {
  if (!range.value) {
    return 0;
  }
  const span = range.value.endMs - range.value.startMs;
  if (!(span > 0)) {
    return 0;
  }
  return Math.max(
    0,
    Math.min(100, ((cursorMs.value - range.value.startMs) / span) * 100),
  );
});
const cursorLabelTransform = computed(() => {
  const position = cursorPercent.value;
  return position > 90
    ? "translateX(-90%)"
    : position < 10
      ? "translateX(-10%)"
      : "translateX(-50%)";
});
const timelineTicks = computed(() => {
  if (!range.value) {
    return [];
  }
  const span = range.value.endMs - range.value.startMs;
  return Array.from({ length: 7 }, (_, index) => {
    const timeMs = range.value.startMs + (span * index) / 6;
    return {
      timeMs,
      label: formatClock(timeMs),
    };
  });
});
const sustainedBandStyle = computed(() => {
  if (!range.value || !windowDocument.value) {
    return null;
  }
  const bounds = windowDocument.value.bounds || {};
  const start = parseTime(
    bounds.sustained_start || eventDocument.value?.started_at,
  );
  const end = parseTime(
    bounds.sustained_end ||
      eventDocument.value?.recovered_at ||
      bounds.available_end,
  );
  if (start === null || end === null || !(end > start)) {
    return null;
  }
  const span = range.value.endMs - range.value.startMs;
  if (!(span > 0)) {
    return null;
  }
  const clippedStart = Math.max(range.value.startMs, Math.min(range.value.endMs, start));
  const clippedEnd = Math.max(range.value.startMs, Math.min(range.value.endMs, end));
  if (!(clippedEnd > clippedStart)) {
    return null;
  }
  return {
    left: `${((clippedStart - range.value.startMs) / span) * 100}%`,
    width: `${((clippedEnd - clippedStart) / span) * 100}%`,
  };
});
const sustainedStartMs = computed(() => {
  const value =
    windowDocument.value?.bounds?.sustained_start ||
    eventDocument.value?.started_at;
  return parseTime(value);
});
const sustainedEndMs = computed(() => {
  const value =
    windowDocument.value?.bounds?.sustained_end ||
    eventDocument.value?.recovered_at ||
    windowDocument.value?.bounds?.available_end;
  return parseTime(value);
});
const frame = computed(() => {
  if (!windowDocument.value || !playback.value) {
    return null;
  }
  return projectWindow(windowDocument.value, playback.value.timeMs);
});
const peakMoment = computed(() =>
  windowDocument.value ? findPeakMoment(windowDocument.value) : null,
);
const keyMoments = computed(() =>
  windowDocument.value ? buildKeyMoments(windowDocument.value) : [],
);
const momentDots = computed(() => {
  if (!range.value) {
    return [];
  }
  const span = range.value.endMs - range.value.startMs;
  if (!(span > 0)) {
    return [];
  }
  return keyMoments.value
    .filter(
      (moment) =>
        moment.kind === "event" ||
        moment.kind === "peak" ||
        moment.kind === "joint" ||
        moment.kind === "timeline",
    )
    .map((moment) => ({
      ...moment,
      left: `${((moment.timeMs - range.value.startMs) / span) * 100}%`,
    }));
});
const activeMomentId = computed(() => {
  let match = null;
  let distance = Infinity;
  for (const moment of keyMoments.value) {
    const currentDistance = Math.abs(moment.timeMs - cursorMs.value);
    if (currentDistance < distance) {
      distance = currentDistance;
      match = moment;
    }
  }
  return match && distance <= 1000 ? match.id : null;
});
const missingTracks = computed(() =>
  (frame.value?.trackList || []).filter(
    (item) => item.state === "missing",
  ),
);
const postWindowPending = computed(
  () => windowDocument.value?.bounds?.post_window_pending === true,
);
const downsampled = computed(() => {
  if (windowDocument.value?.downsampled) {
    return true;
  }
  return (windowDocument.value?.tracks || []).some((track) =>
    (track.samples || []).some(
      (sample) =>
        sample.downsampled ||
        sample.provenance === "downsampled_statistic",
    ),
  );
});
const windowQualityLabel = computed(() => {
  const state = windowDocument.value?.state;
  if (state === "partial") {
    return "部分证据";
  }
  if (state === "unavailable") {
    return "窗口不可用";
  }
  return "窗口可用";
});
const workloadProjection = computed(
  () => frame.value?.tracks?.["workload.sql"] || null,
);
const joint = computed(() => windowDocument.value?.joint || null);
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
const jointIntervalRows = computed(() => {
  if (!joint.value || !range.value) {
    return [];
  }
  const startMs = range.value.startMs;
  const endMs = range.value.endMs;
  const span = endMs - startMs;
  const rows = new Map();
  for (const interval of joint.value.intervals || []) {
    const start = parseTime(interval?.start_at);
    const end = parseTime(interval?.end_at);
    if (start === null || end === null) {
      continue;
    }
    const intervalEnd = Math.max(start, end);
    if (intervalEnd < startMs || start > endMs) {
      continue;
    }
    const clippedStart = Math.max(start, startMs);
    const clippedEnd = Math.max(
      clippedStart,
      Math.min(intervalEnd, endMs),
    );
    const left =
      span > 0
        ? Math.max(
            0,
            Math.min(99, ((clippedStart - startMs) / span) * 100),
          )
        : 0;
    const width =
      span > 0
        ? Math.max(
            0.8,
            Math.min(
              100 - left,
              ((clippedEnd - clippedStart) / span) * 100,
            ),
          )
        : 0;
    const key = `${interval.side}:${interval.signal}`;
    if (!rows.has(key)) {
      rows.set(key, {
        key,
        label: `${jointSideLabel(interval.side)} · ${jointSignalLabel(interval.signal)}`,
        intervals: [],
      });
    }
    const reasonText = interval.reason
      ? jointEvidenceLabel(interval.reason)
      : "";
    const titleParts = [
      jointSideLabel(interval.side),
      jointSignalLabel(interval.signal),
      jointIntervalKindLabel(interval.kind),
      interval.known ? "区间已知" : "先后未知",
    ];
    if (interval.pool_alias) {
      titleParts.push(interval.pool_alias);
    }
    if (reasonText) {
      titleParts.push(reasonText);
    }
    rows.get(key).intervals.push({
      ...interval,
      left: `${left}%`,
      width: `${width}%`,
      ariaLabel: titleParts.join(" · "),
      title: titleParts.join(" · "),
    });
  }
  return [...rows.values()];
});
const jointMarkerItems = computed(() => {
  if (!joint.value || !range.value) {
    return [];
  }
  const span = range.value.endMs - range.value.startMs;
  const markers = [];
  for (const marker of joint.value.markers || []) {
    const timeMs = parseTime(marker?.at);
    if (
      timeMs === null ||
      timeMs < range.value.startMs ||
      timeMs > range.value.endMs
    ) {
      continue;
    }
    const kindLabel = jointMarkerKindLabel(marker.kind);
    const codeLabel = marker.code
      ? jointEvidenceLabel(marker.code)
      : "";
    markers.push({
      ...marker,
      left:
        span > 0
          ? `${Math.max(
              0,
              Math.min(100, ((timeMs - range.value.startMs) / span) * 100),
            )}%`
          : "0%",
      label: codeLabel ? `${kindLabel} · ${codeLabel}` : kindLabel,
      timeText: formatClock(timeMs),
    });
  }
  return markers;
});
const activeSqlSamples = computed(() => {
  if (workloadProjection.value?.state !== "ok") {
    return [];
  }
  return workloadProjection.value.samples || [];
});
const selectedSql = computed(() =>
  selectSqlSample(activeSqlSamples.value, selectedKey.value),
);
const selectedSqlLabels = computed(() => {
  const labels = selectedSql.value?.labels || {};
  return [
    ["scope", "范围"],
    ["database", "数据库"],
    ["digest", "摘要"],
    ["template_status", "模板状态"],
    ["change_status", "变化状态"],
  ]
    .filter(([key]) => labels[key])
    .map(([key, label]) => ({ label, value: labels[key] }));
});
const sqlMetricDefinitions = [
  {
    key: "completions_per_second",
    label: "每秒完成次数",
    unit: "operations/second",
  },
  {
    key: "average_duration_ms",
    label: "平均耗时",
    unit: "milliseconds",
  },
  {
    key: "rows_examined_per_second",
    label: "每秒检查行数",
    unit: "rows/second",
  },
  {
    key: "rows_examined_per_completion",
    label: "每次检查行数",
    unit: "rows/operation",
  },
  {
    key: "rows_sent_per_second",
    label: "每秒返回行数",
    unit: "rows/second",
  },
  {
    key: "rows_affected_per_second",
    label: "每秒影响行数",
    unit: "rows/second",
  },
  {
    key: "errors_per_second",
    label: "每秒错误数",
    unit: "errors/second",
  },
  {
    key: "no_index_used_per_second",
    label: "每秒无索引执行",
    unit: "operations/second",
  },
];
const selectedSqlMetrics = computed(() => {
  const sample = selectedSql.value;
  if (!sample) {
    return [];
  }
  return sqlMetricDefinitions
    .map((definition) => {
      const summary = sample.summaries?.[definition.key];
      const value = sample.values?.[definition.key];
      if (summary) {
        return {
          ...definition,
          valueText: `均值 ${formatMetric(summary.average, definition.unit)}`,
          detailText: `范围 ${formatMetric(summary.min, definition.unit)}–${formatMetric(summary.max, definition.unit)} · 末值 ${formatMetric(summary.last, definition.unit)}`,
        };
      }
      if (value === null || value === undefined || !Number.isFinite(Number(value))) {
        return null;
      }
      return {
        ...definition,
        valueText: formatMetric(value, definition.unit),
        detailText: "",
      };
    })
    .filter(Boolean);
});
const selectedSqlDetails = computed(() =>
  parseDetails(selectedSql.value?.details),
);
const selectedSqlInterval = computed(() => {
  const sample = selectedSql.value;
  if (!sample?.start_at || !sample?.end_at) {
    return "";
  }
  return `${formatDateTime(sample.start_at)} — ${formatDateTime(sample.end_at)}`;
});
const overviewHref = computed(() =>
  buildNavigationUrl({
    ...navigationSnapshot(),
    view: "overview",
    event: "",
  }),
);
const diagnosticHref = computed(() =>
  buildNavigationUrl({
    ...navigationSnapshot(),
    view: "diagnosis",
    event: props.eventId,
  }),
);
const loginHref = computed(() => buildLoginUrl(navigationSnapshotUrl()));

function navigationSnapshot(overrides = {}) {
  return {
    ...navigationContext.value,
    view: "replay",
    event: props.eventId,
    at: playback.value
      ? new Date(playback.value.timeMs).toISOString()
      : navigationContext.value.at,
    template: selectedKey.value,
    ...overrides,
  };
}

function navigationSnapshotUrl(overrides = {}) {
  return buildNavigationUrl(navigationSnapshot(overrides));
}

function parseTime(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  const parsed = typeof value === "number" ? value : Date.parse(value);
  return Number.isNaN(parsed) ? null : parsed;
}

function eventSummaryReason(event) {
  if (event?.state === "active") {
    return "当前事件";
  }
  return "历史事件";
}

function eventInstanceLabel(event) {
  return event?.instance_id || "—";
}

function eventReplayHref(event) {
  if (event?.id === props.eventId && playback.value) {
    return buildNavigationUrl(
      navigationSnapshot({ event: event.id }),
    );
  }
  let base = navigationContext.value;
  if (
    event?.instance_id &&
    base.instance &&
    event.instance_id !== base.instance
  ) {
    base = changeNavigationInstance(base, event.instance_id);
  } else if (event?.instance_id && !base.instance) {
    base = { ...base, instance: event.instance_id };
  }
  return buildNavigationUrl({
    ...base,
    view: "replay",
    event: event?.id || "",
    instance: event?.instance_id || base.instance,
    from: "",
    to: "",
    at: "",
    template: "",
    cursor: "",
    sqlView: "",
  });
}

const allEvents = computed(() => {
  const list = eventsDocument.value?.events;
  if (Array.isArray(list) && list.length > 0) {
    if (
      !eventDocument.value ||
      list.some((event) => event.id === eventDocument.value.id)
    ) {
      return list;
    }
    return [eventDocument.value, ...list];
  }
  if (eventDocument.value) {
    return [eventDocument.value];
  }
  return [];
});
const currentEvents = computed(() =>
  allEvents.value.filter((event) => event.state === "active"),
);
const historyEvents = computed(() =>
  allEvents.value.filter((event) => event.state !== "active"),
);
const currentObservations = computed(() =>
  (eventsDocument.value?.observations || []).filter(
    (observation) =>
      !observation.event_id &&
      (observation.state === "pending" ||
        observation.state === "short_peak"),
  ),
);
const eventTabCounts = computed(() => ({
  current: currentEvents.value.length + currentObservations.value.length,
  history: historyEvents.value.length,
}));
const visibleEvents = computed(() =>
  eventTab.value === "current" ? currentEvents.value : historyEvents.value,
);
const visibleObservations = computed(() =>
  eventTab.value === "current" ? currentObservations.value : [],
);

const errorAction = computed(() => {
  const error = pageError.value;
  if (!error) {
    return null;
  }
  if (error.kind === "auth") {
    return { href: loginHref.value, label: "重新登录" };
  }
  if (error.kind === "permission") {
    return { href: diagnosticHref.value, label: "查看事件详情" };
  }
  if (
    error.kind === "unconfirmed" ||
    error.kind === "expired" ||
    error.kind === "mismatch"
  ) {
    return {
      href: diagnosticHref.value,
      label: "查看事件详情",
    };
  }
  if (error.kind === "not_found") {
    return { href: overviewHref.value, label: "返回实例总览" };
  }
  if (error.kind === "empty") {
    return { href: overviewHref.value, label: "返回实例总览" };
  }
  return null;
});
const errorCanRetry = computed(() =>
  ["server", "invalid", "unavailable"].includes(pageError.value?.kind),
);

function classifyError(error, fallback = "无法读取事件现场") {
  const status = Number(error?.status) || 0;
  const code = error?.code || "";
  if (status === 401) {
    return {
      kind: "auth",
      status,
      code,
      title: "会话已失效",
      message: "当前登录会话不可用，请重新登录后打开该事件现场。",
    };
  }
  const failure = classifyEventFailure(error, fallback);
  const kindByFailure = {
    permission: "permission",
    not_found: "not_found",
    unconfirmed: "unconfirmed",
    instance_mismatch: "mismatch",
    expired: "expired",
    invalid_query: "invalid",
    unavailable: "server",
  };
  return {
    ...failure,
    status,
    code,
    kind: kindByFailure[failure.kind] || "server",
  };
}

function stopPlaybackLoop() {
  if (animationFrame) {
    window.cancelAnimationFrame(animationFrame);
    animationFrame = 0;
  }
  lastFrameAt = null;
}

function syncUrl() {
  if (!playback.value || !windowDocument.value) {
    return;
  }
  if (urlTimer !== null) {
    window.clearTimeout(urlTimer);
    urlTimer = null;
  }
  const nextPath = navigationSnapshotUrl();
  const currentPath = `${window.location.pathname}${window.location.search}`;
  if (currentPath !== nextPath) {
    try {
      replaceHistoryUrl(nextPath);
    } catch {
      // URL synchronization is optional for restricted browsers.
    }
  }
}

function scheduleUrlSync() {
  if (urlTimer !== null) {
    return;
  }
  urlTimer = window.setTimeout(() => {
    urlTimer = null;
    syncUrl();
  }, 500);
}

function tick(now) {
  animationFrame = 0;
  if (!playback.value?.playing) {
    lastFrameAt = null;
    return;
  }
  if (lastFrameAt === null) {
    lastFrameAt = now;
  }
  const elapsed = Math.min(Math.max(now - lastFrameAt, 0), 1000);
  lastFrameAt = now;
  playback.value = advancePlayback(playback.value, elapsed);
  if (playback.value.playing) {
    scheduleUrlSync();
    animationFrame = window.requestAnimationFrame(tick);
  } else {
    lastFrameAt = null;
    syncUrl();
  }
}

function ensurePlaybackLoop() {
  if (!animationFrame) {
    lastFrameAt = window.performance.now();
    animationFrame = window.requestAnimationFrame(tick);
  }
}

function toggleReplay() {
  if (!playback.value) {
    return;
  }
  playback.value = togglePlayback(playback.value);
  if (playback.value.playing) {
    ensurePlaybackLoop();
  } else {
    stopPlaybackLoop();
    syncUrl();
  }
}

function changeSpeed(event) {
  if (!playback.value) {
    return;
  }
  playback.value = setPlaybackSpeed(
    playback.value,
    Number(event.target.value),
  );
  if (playback.value.playing) {
    lastFrameAt = window.performance.now();
  }
}

function dragCursor(event) {
  if (!playback.value) {
    return;
  }
  stopPlaybackLoop();
  playback.value = seekPlayback(
    playback.value,
    Number(event.target.value),
  );
  syncUrl();
}

function jumpTo(timeMs) {
  if (!playback.value) {
    return;
  }
  stopPlaybackLoop();
  playback.value = seekPlayback(playback.value, timeMs);
  syncUrl();
}

function jumpPeak() {
  if (peakMoment.value) {
    jumpTo(peakMoment.value.timeMs);
  }
}

function selectSql(sample) {
  const key = sqlSelectionKey(sample);
  selectedKey.value = selectedKey.value === key ? "" : key;
  syncUrl();
}

function returnToLogin() {
  navigateToLogin(`${window.location.pathname}${window.location.search}`);
}

async function loadReplay() {
  if (playback.value && windowDocument.value) {
    syncUrl();
  }
  stopPlaybackLoop();
  loading.value = true;
  pageError.value = null;
  sidebarError.value = "";
  logoutError.value = "";
  try {
    if (emptyState.value) {
      session.value = await getSession();
      pageError.value = {
        ...emptyState.value,
        status: 200,
        code: "no_event",
      };
      return;
    }
    const [sessionDocument, eventDetail] = await Promise.all([
      getSession(),
      getEvent(props.eventId),
    ]);
    session.value = sessionDocument;
    detail.value = eventDetail;
    const recordFailure = resolveEventRecordFailure(
      eventDetail,
      navigationContext.value.instance,
    );
    if (recordFailure) {
      pageError.value = {
        ...recordFailure,
        kind:
          recordFailure.kind === "instance_mismatch"
            ? "mismatch"
            : "unavailable",
        status: recordFailure.kind === "instance_mismatch" ? 409 : 200,
        code: recordFailure.kind,
      };
      return;
    }
    if (!eventDetail?.confirmed || !eventDetail?.event) {
      pageError.value = {
        kind: "unconfirmed",
        status: 409,
        code: "event_not_confirmed",
        title: "事件尚未确认",
        message: "当前只有异常观察现场，尚未生成可回放的事件窗口。",
      };
      return;
    }

    const windowParams = {};
    if (navigationContext.value.instance) {
      windowParams.instance_id = navigationContext.value.instance;
    }
    if (navigationContext.value.from) {
      windowParams.from = navigationContext.value.from;
    }
    if (navigationContext.value.to) {
      windowParams.to = navigationContext.value.to;
    }
    const [windowResult, eventsResult] = await Promise.allSettled([
      getEventWindow(props.eventId, windowParams),
      getEvents(),
    ]);
    if (windowResult.status === "rejected") {
      throw windowResult.reason;
    }
    if (eventsResult.status === "fulfilled") {
      eventsDocument.value = eventsResult.value;
    } else {
      if (eventsResult.reason?.status === 401) {
        returnToLogin();
        return;
      }
      sidebarError.value =
        "无法读取事件记录";
    }

    const document = windowResult.value;
    const windowFailure = resolveReplayWindowFailure(document);
    if (windowFailure) {
      pageError.value = {
        ...windowFailure,
        kind: "unavailable",
        status: 200,
        code: "window_unavailable",
      };
      return;
    }
    windowDocument.value = document;
    const location = readReplayLocation(window.location.search, document);
    playback.value = createPlaybackState(document, {
      initialTimeMs: navigationContext.value.at
        ? Date.parse(navigationContext.value.at)
        : initialReplayTime(document, window.location.search),
      speed: 20,
    });
    selectedKey.value =
      location.selected || navigationContext.value.template || "";
    eventTab.value =
      eventDetail.event.state === "active" ? "current" : "history";
    syncUrl();
  } catch (error) {
    if (error?.status === 401) {
      returnToLogin();
      return;
    }
    pageError.value = classifyError(error);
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

function syncBeforeLeave() {
  syncUrl();
}

onMounted(() => {
  window.addEventListener("pagehide", syncBeforeLeave);
  window.addEventListener("beforeunload", syncBeforeLeave);
  void loadReplay();
});
onBeforeUnmount(() => {
  window.removeEventListener("pagehide", syncBeforeLeave);
  window.removeEventListener("beforeunload", syncBeforeLeave);
  stopPlaybackLoop();
  if (urlTimer !== null) {
    window.clearTimeout(urlTimer);
    urlTimer = null;
  }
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
          <a class="nav-item nav-link" :href="overviewHref">
            <LayoutGrid :size="16" aria-hidden="true" />
            实例总览
          </a>
          <a class="nav-item nav-link" :href="diagnosticHref">
            <Activity :size="16" aria-hidden="true" />
            异常诊断
          </a>
          <span class="nav-item is-active" aria-current="page">
            <Rewind :size="16" aria-hidden="true" />
            现场回放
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
            v-if="session"
            class="ghost-button"
            type="button"
            :disabled="loggingOut"
            @click="signOut"
          >
            <LogOut :size="16" aria-hidden="true" />
            {{ loggingOut ? "正在退出" : "退出" }}
          </button>
          <a v-else class="ghost-button button-link" :href="loginHref">
            重新登录
          </a>
        </div>
      </div>
    </header>

    <p v-if="logoutError" class="inline-error replay-global-error" role="alert">
      <CircleAlert :size="16" aria-hidden="true" />
      {{ logoutError }}
    </p>

    <main v-if="loading" class="loading-state replay-state" aria-live="polite">
      <RefreshCw class="spin" :size="20" aria-hidden="true" />
      正在读取事件现场窗口
    </main>

    <main v-else-if="pageError" class="replay-page replay-page-error">
      <section class="error-state" role="alert">
        <CircleAlert :size="24" aria-hidden="true" />
        <div>
          <h2>{{ pageError.title }}</h2>
          <p class="replay-error-copy">{{ pageError.message }}</p>
          <div class="replay-error-actions">
            <button
              v-if="errorCanRetry"
              class="secondary-button"
              type="button"
              @click="loadReplay"
            >
              <RefreshCw :size="16" aria-hidden="true" />
              重新读取
            </button>
            <a
              v-if="errorAction"
              class="secondary-button button-link"
              :href="errorAction.href"
            >
              {{ errorAction.label }}
            </a>
          </div>
        </div>
      </section>
    </main>

    <div
      v-else-if="windowDocument && playback"
      class="replay-page replay-layout"
    >
      <aside class="replay-sidebar" aria-label="事件记录">
        <header class="sidebar-heading">
          <div>
            <p class="section-label">
              <List :size="13" aria-hidden="true" />
              EVENT LOG
            </p>
            <h1>事件记录</h1>
          </div>
          <span>{{ allEvents.length + currentObservations.length }} 条</span>
        </header>

        <div class="sidebar-tabs" role="tablist" aria-label="事件记录范围">
          <button
            type="button"
            role="tab"
            :aria-selected="eventTab === 'current'"
            :class="{ 'is-active': eventTab === 'current' }"
            @click="eventTab = 'current'"
          >
            当前
            <b>{{ eventTabCounts.current }}</b>
          </button>
          <button
            type="button"
            role="tab"
            :aria-selected="eventTab === 'history'"
            :class="{ 'is-active': eventTab === 'history' }"
            @click="eventTab = 'history'"
          >
            历史
            <b>{{ eventTabCounts.history }}</b>
          </button>
        </div>

        <div v-if="sidebarError" class="sidebar-notice" role="status">
          <CircleAlert :size="14" aria-hidden="true" />
          {{ sidebarError }}
        </div>

        <div class="sidebar-events">
          <a
            v-for="event in visibleEvents"
            :key="event.id"
            class="event-record"
            :class="{
              'is-selected': event.id === eventId,
              'is-current': event.state === 'active',
            }"
            :href="eventReplayHref(event)"
          >
            <span class="event-record-top">
              <time :datetime="event.started_at">
                {{ formatDateTime(event.started_at) }}
              </time>
              <span class="event-record-state">
                {{ eventSummaryReason(event) }}
              </span>
            </span>
            <strong>{{ symptomLabel(event.symptom) }}</strong>
            <small>{{ eventInstanceLabel(event) }}</small>
          </a>

          <div
            v-for="observation in visibleObservations"
            :key="observation.id"
            class="event-record is-unconfirmed"
          >
            <span class="event-record-top">
              <time :datetime="observation.started_at">
                {{ formatDateTime(observation.started_at) }}
              </time>
              <span class="event-record-state">尚未确认</span>
            </span>
            <strong>{{ symptomLabel(observation.symptom || "unknown") }}</strong>
            <small>{{ observation.instance_id || "—" }}</small>
          </div>

          <p
            v-if="visibleEvents.length === 0 && visibleObservations.length === 0"
            class="sidebar-empty"
          >
            {{ eventTab === "current" ? "当前没有异常事件" : "没有历史事件" }}
          </p>
        </div>
      </aside>

      <main class="replay-main">
        <header class="replay-title-band">
          <div>
            <p class="section-label">
              <Rewind :size="14" aria-hidden="true" />
              现场回放
            </p>
            <div class="replay-title-line">
              <h1>{{ eventTitle }}</h1>
              <span class="event-state" :class="eventStateClass">
                {{ eventStateLabel }}
              </span>
              <span class="replay-flag">{{ windowQualityLabel }}</span>
              <span v-if="downsampled" class="replay-flag is-warning">
                包含降采样
              </span>
              <span v-if="postWindowPending" class="replay-flag is-warning">
                后窗待补齐
              </span>
            </div>
            <p class="event-subline">
              <span>
                <Database :size="14" aria-hidden="true" />
                实例 <strong>{{ instanceID }}</strong>
              </span>
              <span>
                <History :size="14" aria-hidden="true" />
                事件编号 <code>{{ eventDocument?.id || eventId }}</code>
              </span>
              <span>
                <Clock3 :size="14" aria-hidden="true" />
                窗口 {{ formatDateTime(range.startMs) }} — {{ formatDateTime(range.endMs) }}
              </span>
            </p>
          </div>
          <div class="replay-title-actions">
            <button
              class="secondary-button"
              type="button"
              @click="loadReplay"
            >
              <RefreshCw :size="16" aria-hidden="true" />
              刷新窗口
            </button>
            <a
              class="primary-button button-link"
              :href="diagnosticHref"
            >
              <Activity :size="16" aria-hidden="true" />
              返回诊断
            </a>
          </div>
        </header>

        <section class="replay-toolbar" aria-label="回放控制">
          <button
            class="play-button"
            type="button"
            :aria-label="playback.playing ? '暂停回放' : '播放回放'"
            :title="playback.playing ? '暂停回放' : '播放回放'"
            @click="toggleReplay"
          >
            <Pause v-if="playback.playing" :size="18" aria-hidden="true" />
            <Play v-else :size="18" aria-hidden="true" />
          </button>

          <div class="replay-clock">
            <small>当前游标</small>
            <strong>{{ formatDateTime(cursorMs) }}</strong>
          </div>

          <input
            class="timeline-range"
            type="range"
            aria-label="回放时间"
            :min="range.startMs"
            :max="range.endMs"
            :value="cursorMs"
            step="1"
            :disabled="range.endMs <= range.startMs"
            @input="dragCursor"
          />

          <label class="speed-control">
            <span>速度</span>
            <select
              :value="playback.speed"
              aria-label="回放速度"
              @change="changeSpeed"
            >
              <option
                v-for="speed in PLAYBACK_SPEEDS"
                :key="speed"
                :value="speed"
              >
                {{ speed }}×
              </option>
            </select>
          </label>

          <button
            class="peak-button"
            type="button"
            :disabled="!peakMoment"
            @click="jumpPeak"
          >
            <Pin :size="15" aria-hidden="true" />
            峰值
          </button>
        </section>

        <section class="replay-timeline" aria-label="窗口时间轴">
          <div class="timeline-caption">
            <span>
              <Clock3 :size="13" aria-hidden="true" />
              事件窗口
            </span>
            <span v-if="postWindowPending">
              后窗未补齐，可回放至真实边界
              {{ formatDateTime(range.endMs) }}
            </span>
            <span v-else>
              {{ timelineTicks.length }} 个时间刻度
            </span>
          </div>
          <div class="timeline-track">
            <span
              v-if="sustainedBandStyle"
              class="timeline-sustained"
              :style="sustainedBandStyle"
            ></span>
            <span
              v-for="dot in momentDots"
              :key="`${dot.id}-${dot.left}`"
              class="timeline-dot"
              :class="`dot-${dot.kind}`"
              :style="{ left: dot.left }"
              :title="dot.label"
            ></span>
            <span
              class="timeline-cursor"
              :style="{ left: `${cursorPercent}%` }"
            >
              <span
                class="timeline-cursor-label"
                :style="{ transform: cursorLabelTransform }"
              >
                {{ formatClock(cursorMs) }}
              </span>
            </span>
          </div>
          <div class="timeline-ticks" aria-hidden="true">
            <span v-for="tick in timelineTicks" :key="tick.timeMs">
              {{ tick.label }}
            </span>
          </div>
        </section>

        <div
          v-if="missingTracks.length > 0"
          class="cursor-missing-note"
          role="status"
        >
          <CircleAlert :size="15" aria-hidden="true" />
          此刻 {{ missingTracks.length }} 条轨道缺样，未沿用上一帧或实时值。
        </div>

        <section class="replay-tracks" aria-labelledby="replay-tracks-title">
          <header class="replay-section-heading">
            <div>
              <p class="section-label">SYNCED TRACKS</p>
              <h2 id="replay-tracks-title">同步轨道</h2>
            </div>
            <span>{{ windowDocument.tracks.length }} 条 · 同一游标</span>
          </header>

          <section
            v-if="joint"
            class="replay-joint"
            aria-label="数据库与应用联合回放"
          >
            <header class="replay-joint-head">
              <div>
                <p class="section-label">JOINT TIMELINE</p>
                <h3>数据库 / 应用联合</h3>
              </div>
              <div class="replay-joint-status">
                <span class="replay-flag">
                  {{ jointOrderLabel(joint.order) }}
                </span>
                <span
                  class="confidence-badge"
                  :class="`confidence-${joint.confidence || 'unknown'}`"
                >
                  置信度 {{ jointConfidenceLabel(joint.confidence) }}
                </span>
              </div>
            </header>

            <p class="replay-joint-conclusion">
              {{ jointConclusionLabel(joint.conclusion) }}
            </p>
            <div class="replay-joint-sides">
              <span v-for="item in jointSideItems" :key="item.key">
                {{ item.label }}：
                <strong>{{ jointSideStateLabel(item.side.state) }}</strong>
                <small v-if="item.side.reason">
                  · {{ jointEvidenceLabel(item.side.reason) }}
                </small>
              </span>
            </div>

            <div v-if="jointMarkerItems.length" class="joint-marker-list">
              <span
                v-for="marker in jointMarkerItems"
                :key="marker.id"
                class="joint-marker-chip"
                :class="`joint-marker-${marker.kind}`"
                :title="marker.label"
              >
                <time>{{ marker.timeText }}</time>
                {{ marker.label }}
              </span>
            </div>

            <div v-if="jointIntervalRows.length" class="joint-row-list">
              <div
                v-for="row in jointIntervalRows"
                :key="row.key"
                class="joint-row"
              >
                <span class="joint-row-label">{{ row.label }}</span>
                <div class="joint-row-plot">
                  <span
                    v-for="interval in row.intervals"
                    :key="interval.id"
                    class="joint-interval"
                    :class="[
                      `joint-side-${interval.side}`,
                      `joint-kind-${interval.kind}`,
                      { 'is-unknown': !interval.known },
                    ]"
                    :style="{ left: interval.left, width: interval.width }"
                    :title="interval.title"
                    :aria-label="interval.ariaLabel"
                  ></span>
                  <span
                    class="joint-cursor-line"
                    :style="{ left: `${cursorPercent}%` }"
                    aria-hidden="true"
                  ></span>
                </div>
              </div>
            </div>
            <p v-else class="joint-empty">
              当前窗口没有可对齐的联合区间。
            </p>
          </section>

          <ReplayTrackLane
            v-for="track in windowDocument.tracks"
            :key="track.key"
            :track="track"
            :projection="frame.tracks[track.key]"
            :range="range"
            :sustained-start-ms="sustainedStartMs"
            :sustained-end-ms="sustainedEndMs"
          />
        </section>

        <section class="replay-scene">
          <div class="sql-scene">
            <header class="replay-section-heading">
              <div>
                <p class="section-label">WORKLOAD</p>
                <h2>此刻的 SQL</h2>
              </div>
              <span>{{ activeSqlSamples.length }} 条窗口样本</span>
            </header>

            <div
              v-if="workloadProjection?.state !== 'ok'"
              class="scene-empty"
            >
              <CircleAlert :size="18" aria-hidden="true" />
              <div>
                <strong>此刻 SQL 样本缺样</strong>
                <p>{{ gapReasonLabel(workloadProjection?.reason) }}</p>
              </div>
            </div>

            <div
              v-else-if="activeSqlSamples.length === 0"
              class="scene-empty"
            >
              <List :size="18" aria-hidden="true" />
              <div>
                <strong>此刻没有 SQL 窗口样本</strong>
                <p>Server 返回的游标位置没有对应工作负载记录。</p>
              </div>
            </div>

            <div v-else class="sql-list">
              <button
                v-for="sample in activeSqlSamples"
                :key="sample.id"
                class="sql-row"
                :class="{
                  'is-selected': sqlSelectionKey(sample) === selectedKey,
                }"
                type="button"
                @click="selectSql(sample)"
              >
                <span class="sql-row-main">
                  <strong>{{ templateText(sample) }}</strong>
                  <small>
                    {{ sample.labels?.scope || "范围未知" }} ·
                    {{ sample.labels?.database || "数据库未标注" }} ·
                    {{ sample.labels?.digest || sample.id }}
                  </small>
                </span>
                <span class="sql-row-values">
                  <b>
                    {{
                      formatMetric(
                        sample.values?.completions_per_second,
                        "operations/second",
                      )
                    }}
                  </b>
                  <small>
                    平均
                    {{
                      formatMetric(
                        sample.values?.average_duration_ms,
                        "milliseconds",
                      )
                    }}
                  </small>
                  <span class="provenance-chip">
                    {{ provenanceLabel(sample) }}
                  </span>
                  <time :datetime="sample.captured_at">
                    {{ formatClock(sample.captured_at) }}
                  </time>
                </span>
              </button>
            </div>

            <article v-if="selectedSql" class="sql-detail">
              <header class="sql-detail-heading">
                <div>
                  <strong>{{ templateText(selectedSql) }}</strong>
                  <small>
                    {{ selectedSqlDetails?.template?.scope || selectedSql.labels?.scope || "范围未知" }}
                    · {{ selectedKey }}
                  </small>
                </div>
                <span class="provenance-chip is-window">
                  {{ provenanceLabel(selectedSql) }}
                </span>
              </header>
              <dl v-if="selectedSqlMetrics.length" class="sql-metrics">
                <div
                  v-for="metric in selectedSqlMetrics"
                  :key="metric.key"
                >
                  <dt>{{ metric.label }}</dt>
                  <dd>{{ metric.valueText }}</dd>
                  <small v-if="metric.detailText">{{ metric.detailText }}</small>
                </div>
              </dl>
              <div class="sql-detail-meta">
                <span v-for="label in selectedSqlLabels" :key="label.label">
                  <b>{{ label.label }}</b>
                  {{ label.value }}
                </span>
              </div>
              <div class="sql-detail-provenance">
                <span>
                  采集时间
                  <time :datetime="selectedSql.captured_at">
                    {{ formatDateTime(selectedSql.captured_at) }}
                  </time>
                </span>
                <span v-if="selectedSqlInterval">
                  窗口区间 {{ selectedSqlInterval }}
                </span>
                <span v-if="Number(selectedSql.raw_sample_count) > 1">
                  原始样本 {{ selectedSql.raw_sample_count }} 条
                </span>
                <span v-if="selectedSql.aggregation === 'bucket_summary'">
                  聚合方式 {{ selectedSql.aggregation }}
                </span>
              </div>
            </article>

            <div v-else-if="selectedKey" class="scene-empty is-inline">
              <CircleAlert :size="16" aria-hidden="true" />
              <div>
                <strong>所选模板在此时刻没有样本</strong>
                <p>未沿用其他时刻数值；可拖动游标或重新选择此刻的 SQL。</p>
              </div>
            </div>
          </div>

          <div class="moment-scene">
            <header class="replay-section-heading">
              <div>
                <p class="section-label">TIMELINE</p>
                <h2>关键时刻</h2>
              </div>
              <span>{{ keyMoments.length }} 个定位点</span>
            </header>
            <div class="moment-list">
              <button
                v-for="moment in keyMoments"
                :key="moment.id"
                class="moment-row"
                :class="{ 'is-active': activeMomentId === moment.id }"
                type="button"
                @click="jumpTo(moment.timeMs)"
              >
                <time>{{ formatClock(moment.timeMs) }}</time>
                <span>{{ moment.label }}</span>
                <small v-if="moment.detail">{{ moment.detail }}</small>
              </button>
            </div>
          </div>
        </section>
      </main>
    </div>
  </div>
</template>

<style scoped>
.replay-state {
  width: min(100% - 48px, 1280px);
  margin: 22px auto 0;
}

.replay-global-error {
  width: min(100% - 48px, 1532px);
  margin: 14px auto 0;
}

.replay-page {
  width: min(100% - 48px, 1540px);
  margin: 0 auto;
}

.replay-page-error {
  padding: 22px 0 48px;
}

.replay-error-copy {
  max-width: 560px;
  color: var(--muted);
  font-size: 13px;
  line-height: 1.6;
}

.replay-error-actions {
  display: flex;
  flex-wrap: wrap;
  gap: 10px;
}

.replay-layout {
  display: grid;
  grid-template-columns: 264px minmax(0, 1fr);
  align-items: start;
}

.replay-sidebar {
  position: sticky;
  top: 0;
  max-height: 100vh;
  overflow-y: auto;
  padding: 26px 14px 48px 0;
  border-right: 1px solid var(--line);
}

.sidebar-heading {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
  padding: 0 10px 18px;
}

.sidebar-heading h1 {
  margin-top: 4px;
  font-size: 20px;
  font-weight: 650;
}

.sidebar-heading > span {
  color: var(--muted);
  font-family: var(--mono);
  font-size: 11px;
  white-space: nowrap;
}

.sidebar-tabs {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 4px;
  margin: 0 6px 12px;
  padding: 3px;
  border: 1px solid var(--line);
  border-radius: 6px;
  background: var(--canvas-deep);
}

.sidebar-tabs button {
  min-height: 30px;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: 5px;
  border: 0;
  border-radius: 4px;
  background: transparent;
  color: var(--muted);
  cursor: pointer;
  font-size: 12px;
}

.sidebar-tabs button b {
  font-family: var(--mono);
  font-size: 11px;
}

.sidebar-tabs button.is-active {
  background: var(--surface-muted);
  color: var(--ink);
}

.sidebar-notice {
  display: flex;
  align-items: flex-start;
  gap: 6px;
  margin: 0 6px 10px;
  padding: 8px 9px;
  border-left: 2px solid var(--amber);
  background: rgb(227 163 93 / 7%);
  color: var(--amber);
  font-size: 11px;
  line-height: 1.45;
}

.sidebar-events {
  display: grid;
  gap: 5px;
}

.event-record {
  min-width: 0;
  display: grid;
  gap: 5px;
  padding: 13px 11px;
  border: 1px solid transparent;
  border-radius: 6px;
  color: inherit;
  text-decoration: none;
}

a.event-record:hover {
  background: var(--surface);
}

.event-record.is-selected {
  border-color: rgb(116 163 255 / 44%);
  background: var(--surface-raised);
  box-shadow: inset 3px 0 var(--blue);
}

.event-record.is-unconfirmed {
  opacity: 0.72;
}

.event-record-top {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}

.event-record time {
  color: var(--muted);
  font-family: var(--mono);
  font-size: 10px;
}

.event-record-state {
  padding: 1px 5px;
  border: 1px solid var(--line-strong);
  border-radius: 4px;
  color: var(--muted);
  font-size: 9px;
  white-space: nowrap;
}

.event-record.is-current .event-record-state {
  border-color: rgb(227 163 93 / 45%);
  color: var(--amber);
}

.event-record strong {
  color: var(--ink-soft);
  font-size: 13px;
  font-weight: 620;
  overflow-wrap: anywhere;
}

.event-record small {
  color: var(--muted);
  font-family: var(--mono);
  font-size: 10px;
  overflow-wrap: anywhere;
}

.sidebar-empty {
  padding: 18px 10px;
  color: var(--muted);
  font-size: 12px;
}

.replay-main {
  min-width: 0;
  padding: 26px 0 64px clamp(18px, 2.6vw, 40px);
}

.replay-title-band {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 24px;
  padding-bottom: 22px;
  border-bottom: 1px solid var(--line);
}

.replay-title-line {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 9px;
  margin-top: 5px;
}

.replay-title-line h1 {
  font-size: 26px;
  font-weight: 650;
  line-height: 1.25;
}

.replay-flag {
  display: inline-flex;
  align-items: center;
  min-height: 23px;
  padding: 1px 8px;
  border: 1px solid var(--line-strong);
  border-radius: 4px;
  color: var(--muted);
  font-size: 11px;
  white-space: nowrap;
}

.replay-flag.is-warning {
  border-color: rgb(227 163 93 / 42%);
  color: var(--amber);
}

.replay-title-actions {
  display: flex;
  flex-wrap: wrap;
  justify-content: flex-end;
  gap: 9px;
}

.replay-title-actions .primary-button {
  min-height: 34px;
  padding: 0 12px;
  font-size: 13px;
}

.replay-toolbar {
  display: grid;
  grid-template-columns: auto minmax(158px, auto) minmax(160px, 1fr) auto auto;
  align-items: center;
  gap: 13px;
  margin-top: 18px;
  padding: 12px 14px;
  border: 1px solid var(--line);
  border-radius: 8px;
  background: var(--surface);
}

.play-button {
  width: 38px;
  height: 38px;
  display: inline-grid;
  place-items: center;
  flex: none;
  border: 1px solid #5d8ff2;
  border-radius: 50%;
  background: #4f7fdf;
  color: #f7faff;
  cursor: pointer;
}

.play-button:hover {
  background: #5d8ff2;
}

.replay-clock {
  min-width: 0;
  display: grid;
  gap: 1px;
}

.replay-clock small {
  color: var(--muted);
  font-size: 10px;
}

.replay-clock strong {
  color: var(--ink);
  font-family: var(--mono);
  font-size: 12px;
  font-weight: 600;
  white-space: nowrap;
}

.timeline-range {
  width: 100%;
  min-width: 0;
  height: 5px;
  accent-color: var(--blue);
  cursor: pointer;
}

.timeline-range:disabled {
  cursor: default;
  opacity: 0.55;
}

.speed-control {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  color: var(--muted);
  font-size: 11px;
}

.speed-control select {
  height: 30px;
  padding: 0 7px;
  border: 1px solid var(--line-strong);
  border-radius: 5px;
  background: var(--canvas-deep);
  color: var(--ink);
  font-size: 12px;
}

.peak-button {
  min-height: 30px;
  display: inline-flex;
  align-items: center;
  gap: 5px;
  padding: 0 9px;
  border: 1px solid rgb(116 163 255 / 42%);
  border-radius: 5px;
  background: transparent;
  color: var(--blue);
  cursor: pointer;
  font-size: 12px;
  white-space: nowrap;
}

.peak-button:hover:not(:disabled) {
  background: var(--blue-soft);
}

.peak-button:disabled {
  cursor: default;
  opacity: 0.45;
}

.replay-timeline {
  margin-top: 16px;
  padding: 12px 0 4px;
}

.timeline-caption {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  color: var(--muted);
  font-size: 11px;
}

.timeline-caption span {
  display: inline-flex;
  align-items: center;
  gap: 5px;
}

.timeline-track {
  position: relative;
  height: 34px;
  margin-top: 9px;
  border: 1px solid var(--line);
  border-radius: 5px;
  background: var(--canvas-deep);
}

.timeline-sustained {
  position: absolute;
  top: 0;
  bottom: 0;
  background: rgb(227 163 93 / 12%);
  border-right: 1px dashed rgb(227 163 93 / 35%);
  border-left: 1px dashed rgb(227 163 93 / 35%);
}

.timeline-dot {
  position: absolute;
  top: 50%;
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: var(--muted);
  transform: translate(-50%, -50%);
}

.timeline-dot.dot-peak {
  width: 8px;
  height: 8px;
  background: var(--red);
}

.timeline-dot.dot-event {
  background: var(--amber);
}

.timeline-dot.dot-timeline {
  background: var(--teal);
}

.timeline-cursor {
  position: absolute;
  top: -6px;
  bottom: -6px;
  z-index: 2;
  width: 1.5px;
  background: var(--blue);
  pointer-events: none;
}

.timeline-cursor::before {
  position: absolute;
  top: 0;
  left: 0;
  width: 7px;
  height: 7px;
  border-radius: 50%;
  background: var(--blue);
  box-shadow: 0 0 0 4px rgb(116 163 255 / 14%);
  content: "";
  transform: translate(-43%, 0);
}

.timeline-cursor-label {
  position: absolute;
  top: 10px;
  left: 0;
  padding: 2px 5px;
  border-radius: 4px;
  background: #4f7fdf;
  color: #f7faff;
  font-family: var(--mono);
  font-size: 9px;
  white-space: nowrap;
}

.timeline-ticks {
  display: flex;
  justify-content: space-between;
  gap: 4px;
  margin-top: 7px;
  color: var(--muted);
  font-family: var(--mono);
  font-size: 10px;
}

.cursor-missing-note {
  display: flex;
  align-items: flex-start;
  gap: 7px;
  margin-top: 12px;
  padding: 8px 10px;
  border-left: 2px solid var(--amber);
  background: rgb(227 163 93 / 7%);
  color: var(--amber);
  font-size: 11px;
}

.replay-tracks {
  margin-top: 22px;
}

.replay-section-heading {
  display: flex;
  align-items: flex-end;
  justify-content: space-between;
  gap: 14px;
  padding-bottom: 8px;
  border-bottom: 1px solid var(--line-strong);
}

.replay-section-heading h2 {
  margin-top: 3px;
  font-size: 17px;
  font-weight: 630;
}

.replay-section-heading > span {
  color: var(--muted);
  font-size: 11px;
  white-space: nowrap;
}

.replay-scene {
  display: grid;
  grid-template-columns: minmax(0, 1.45fr) minmax(250px, 0.85fr);
  gap: clamp(22px, 3vw, 38px);
  margin-top: 36px;
  padding-top: 18px;
  border-top: 1px solid var(--line);
}

.sql-scene,
.moment-scene {
  min-width: 0;
}

.sql-list {
  display: grid;
  max-height: 330px;
  overflow-y: auto;
}

.sql-row {
  width: 100%;
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 16px;
  padding: 12px 5px;
  border: 0;
  border-bottom: 1px solid var(--line);
  border-left: 2px solid transparent;
  background: transparent;
  color: inherit;
  cursor: pointer;
  text-align: left;
}

.sql-row:hover {
  background: rgb(22 35 52 / 55%);
}

.sql-row.is-selected {
  border-left-color: var(--blue);
  background: var(--surface);
}

.sql-row-main {
  min-width: 0;
  display: grid;
  gap: 4px;
}

.sql-row-main strong {
  color: var(--ink);
  font-family: var(--mono);
  font-size: 12px;
  font-weight: 550;
  line-height: 1.5;
  overflow-wrap: anywhere;
}

.sql-row-main small {
  color: var(--muted);
  font-family: var(--mono);
  font-size: 10px;
  overflow-wrap: anywhere;
}

.sql-row-values {
  flex: none;
  display: grid;
  justify-items: end;
  gap: 2px;
  min-width: 112px;
  text-align: right;
}

.sql-row-values b {
  color: var(--ink-soft);
  font-family: var(--mono);
  font-size: 12px;
}

.sql-row-values small,
.sql-row-values time {
  color: var(--muted);
  font-size: 10px;
}

.provenance-chip {
  display: inline-flex;
  align-items: center;
  min-height: 18px;
  padding: 0 5px;
  border: 1px solid var(--line-strong);
  border-radius: 4px;
  color: var(--ink-soft);
  font-family: var(--mono);
  font-size: 9px;
  white-space: nowrap;
}

.provenance-chip.is-window {
  border-color: rgb(116 163 255 / 42%);
  color: #a9c6ff;
}

.sql-detail {
  margin-top: 16px;
  padding: 16px;
  border: 1px solid var(--line);
  border-radius: 8px;
  background: var(--surface);
}

.sql-detail-heading {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 14px;
  padding-bottom: 12px;
  border-bottom: 1px solid var(--line);
}

.sql-detail-heading > div {
  min-width: 0;
  display: grid;
  gap: 4px;
}

.sql-detail-heading strong {
  color: var(--ink);
  font-family: var(--mono);
  font-size: 12px;
  font-weight: 550;
  line-height: 1.55;
  overflow-wrap: anywhere;
}

.sql-detail-heading small {
  color: var(--muted);
  font-family: var(--mono);
  font-size: 10px;
  overflow-wrap: anywhere;
}

.sql-metrics {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 12px 18px;
  margin: 14px 0 0;
}

.sql-metrics > div {
  min-width: 0;
  display: grid;
  gap: 2px;
}

.sql-metrics dt {
  color: var(--muted);
  font-size: 10px;
}

.sql-metrics dd {
  color: var(--ink);
  font-family: var(--mono);
  font-size: 13px;
  overflow-wrap: anywhere;
}

.sql-metrics small {
  color: var(--muted);
  font-family: var(--mono);
  font-size: 9px;
  line-height: 1.4;
  overflow-wrap: anywhere;
}

.sql-detail-meta,
.sql-detail-provenance {
  display: flex;
  flex-wrap: wrap;
  gap: 5px 12px;
  margin-top: 13px;
  padding-top: 11px;
  border-top: 1px solid var(--line);
  color: var(--muted);
  font-family: var(--mono);
  font-size: 10px;
  overflow-wrap: anywhere;
}

.sql-detail-meta b {
  color: var(--ink-soft);
  font-weight: 600;
}

.sql-detail-provenance time {
  color: var(--ink-soft);
}

.scene-empty {
  display: flex;
  align-items: flex-start;
  gap: 9px;
  padding: 18px 2px;
  color: var(--amber);
  font-size: 12px;
}

.scene-empty strong {
  display: block;
  color: var(--ink-soft);
  font-size: 13px;
}

.scene-empty p {
  margin-top: 2px;
  color: var(--muted);
  font-size: 11px;
  line-height: 1.5;
}

.scene-empty.is-inline {
  margin-top: 12px;
  padding: 12px;
  border-left: 2px solid var(--amber);
  background: rgb(227 163 93 / 6%);
}

.moment-list {
  max-height: 440px;
  overflow-y: auto;
}

.moment-row {
  width: 100%;
  display: grid;
  grid-template-columns: auto minmax(0, 1fr);
  gap: 2px 9px;
  align-items: baseline;
  padding: 10px 3px;
  border: 0;
  border-bottom: 1px solid var(--line);
  background: transparent;
  color: var(--muted);
  cursor: pointer;
  text-align: left;
  font-size: 12px;
}

.moment-row:hover {
  color: var(--ink-soft);
}

.moment-row.is-active {
  color: var(--blue);
  font-weight: 600;
}

.moment-row time {
  color: inherit;
  font-family: var(--mono);
  font-size: 10px;
  white-space: nowrap;
}

.moment-row span {
  overflow-wrap: anywhere;
}

.moment-row small {
  grid-column: 2;
  color: var(--muted);
  font-family: var(--mono);
  font-size: 9px;
  overflow-wrap: anywhere;
}

@media (max-width: 1100px) {
  .replay-layout {
    grid-template-columns: 230px minmax(0, 1fr);
  }
}

@media (max-width: 980px) {
  .replay-layout {
    grid-template-columns: minmax(0, 1fr);
  }

  .replay-sidebar {
    position: static;
    max-height: none;
    padding: 18px 0 14px;
    border-right: 0;
    border-bottom: 1px solid var(--line);
  }

  .sidebar-heading {
    padding-bottom: 12px;
  }

  .sidebar-events {
    grid-template-columns: repeat(auto-fit, minmax(190px, 1fr));
    max-height: 210px;
    overflow-y: auto;
  }

  .replay-main {
    padding: 20px 0 52px;
  }

  .replay-scene {
    grid-template-columns: minmax(0, 1fr);
    gap: 24px;
  }

  .moment-list {
    max-height: 300px;
  }
}

@media (max-width: 760px) {
  .replay-page,
  .replay-state,
  .replay-global-error {
    width: min(100% - 28px, 1540px);
  }

  .replay-title-band {
    flex-direction: column;
    gap: 14px;
  }

  .replay-title-line h1 {
    font-size: 22px;
  }

  .replay-title-actions {
    justify-content: flex-start;
  }

  .replay-toolbar {
    grid-template-columns: auto minmax(0, 1fr) auto;
    gap: 10px;
    padding: 10px;
  }

  .replay-clock {
    grid-column: 2 / -1;
  }

  .timeline-range {
    grid-column: 1 / -1;
    grid-row: 2;
  }

  .speed-control {
    grid-column: 1 / 2;
    grid-row: 3;
  }

  .peak-button {
    grid-column: 3 / 4;
    grid-row: 3;
  }

  .timeline-caption {
    align-items: flex-start;
    flex-direction: column;
    gap: 4px;
  }

  .timeline-ticks span:nth-child(even) {
    visibility: hidden;
  }

  .sql-row {
    flex-direction: column;
    gap: 8px;
  }

  .sql-row-values {
    width: 100%;
    grid-template-columns: repeat(2, minmax(0, auto));
    justify-content: start;
    justify-items: start;
    gap: 3px 10px;
    text-align: left;
  }

  .sql-metrics {
    grid-template-columns: minmax(0, 1fr);
  }
}

@media (max-width: 420px) {
  .replay-toolbar {
    grid-template-columns: auto minmax(0, 1fr);
  }

  .speed-control {
    grid-column: 1 / 2;
    grid-row: 3;
  }

  .peak-button {
    grid-column: 2 / 3;
    grid-row: 3;
    justify-self: end;
  }

  .replay-clock strong {
    font-size: 10px;
  }

  .event-subline {
    font-size: 12px;
  }
}

.replay-joint {
  display: grid;
  gap: 9px;
  margin: 4px 0 16px;
  padding: 13px 15px;
  border: 1px solid var(--line);
  border-radius: 6px;
  background: var(--canvas-deep);
}

.replay-joint-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
}

.replay-joint-head h3 {
  margin-top: 3px;
  color: var(--ink);
  font-size: 14px;
  font-weight: 620;
}

.replay-joint-status {
  display: flex;
  flex-wrap: wrap;
  justify-content: flex-end;
  gap: 6px;
}

.replay-joint-conclusion {
  margin: 0;
  color: var(--ink);
  font-size: 14px;
  font-weight: 600;
  line-height: 1.45;
}

.replay-joint-sides {
  display: flex;
  flex-wrap: wrap;
  gap: 5px 14px;
  color: var(--muted);
  font-size: 11px;
}

.replay-joint-sides strong {
  color: var(--ink-soft);
  font-weight: 600;
}

.replay-joint-sides small {
  color: var(--muted);
  font-size: 10px;
}

.joint-marker-list {
  display: flex;
  flex-wrap: wrap;
  gap: 5px;
}

.joint-marker-chip {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  max-width: 100%;
  padding: 2px 6px;
  border: 1px solid var(--line-strong);
  border-radius: 4px;
  color: var(--ink-soft);
  font-size: 10px;
  line-height: 1.35;
  overflow-wrap: anywhere;
}

.joint-marker-chip time {
  color: var(--muted);
  font-family: var(--mono);
}

.joint-marker-possible_causal {
  border-color: rgb(70 207 179 / 50%);
  color: var(--teal);
}

.joint-marker-order_unknown {
  border-color: rgb(227 163 93 / 55%);
  color: var(--amber);
}

.joint-row-list {
  display: grid;
  gap: 6px;
  padding-top: 2px;
}

.joint-row {
  display: grid;
  grid-template-columns: minmax(132px, 184px) minmax(0, 1fr);
  gap: 10px;
  align-items: center;
}

.joint-row-label {
  color: var(--ink-soft);
  font-size: 11px;
  line-height: 1.35;
  overflow-wrap: anywhere;
}

.joint-row-plot {
  position: relative;
  height: 20px;
  min-width: 0;
  border-left: 1px solid var(--line);
  border-radius: 3px;
  background: rgb(255 255 255 / 3%);
  overflow: hidden;
}

.joint-interval {
  position: absolute;
  top: 4px;
  height: 12px;
  min-width: 2px;
  border: 1px solid currentColor;
  border-radius: 2px;
  background: rgb(116 163 255 / 35%);
  color: var(--blue);
}

.joint-interval.joint-side-database {
  background: rgb(227 163 93 / 35%);
  color: var(--amber);
}

.joint-interval.joint-side-application {
  background: rgb(70 207 179 / 30%);
  color: var(--teal);
}

.joint-interval.joint-kind-observation {
  top: 8px;
  height: 4px;
  opacity: 0.65;
}

.joint-interval.is-unknown {
  border-style: dashed;
  background: repeating-linear-gradient(
    135deg,
    rgb(227 163 93 / 28%) 0 3px,
    transparent 3px 6px
  );
}

.joint-cursor-line {
  position: absolute;
  top: 0;
  bottom: 0;
  width: 1px;
  background: var(--blue);
  opacity: 0.8;
  pointer-events: none;
}

.joint-empty {
  margin: 0;
  color: var(--muted);
  font-size: 11px;
}

@media (max-width: 720px) {
  .replay-joint-head {
    flex-direction: column;
  }

  .replay-joint-status {
    justify-content: flex-start;
  }

  .joint-row {
    grid-template-columns: minmax(96px, 124px) minmax(0, 1fr);
    gap: 7px;
  }

  .joint-row-label {
    font-size: 10px;
  }
}
</style>
