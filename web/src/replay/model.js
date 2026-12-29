import {
  jointEvidenceLabel,
  jointMarkerKindLabel,
} from "../jointPresentation.js";

export const PLAYBACK_SPEEDS = [1, 5, 10, 20, 60];
export const DEFAULT_PLAYBACK_SPEED = 20;

function validTimestamp(value) {
  return (
    Number.isFinite(value) &&
    !Number.isNaN(new Date(value).getTime())
  );
}

function toTimestamp(value) {
  if (value === null || value === undefined || value === "") {
    return null;
  }
  if (typeof value === "number") {
    return validTimestamp(value) ? value : null;
  }
  const raw = String(value).trim();
  if (raw === "") {
    return null;
  }
  if (/^-?\d+$/.test(raw)) {
    const numeric = Number(raw);
    return validTimestamp(numeric) ? numeric : null;
  }
  const parsed = Date.parse(raw);
  return Number.isNaN(parsed) ? null : parsed;
}

function clamp(value, minimum, maximum) {
  return Math.max(minimum, Math.min(maximum, value));
}

function sampleStartMs(sample) {
  return (
    toTimestamp(sample?.start_at) ??
    toTimestamp(sample?.captured_at) ??
    0
  );
}

function sampleEndMs(sample) {
  return (
    toTimestamp(sample?.end_at) ??
    toTimestamp(sample?.captured_at) ??
    sampleStartMs(sample)
  );
}

export function playbackRange(window) {
  const bounds = window?.bounds || {};
  const fallbackStart =
    toTimestamp(bounds.window_start) ??
    toTimestamp(bounds.pre_window_start) ??
    toTimestamp(bounds.sustained_start) ??
    toTimestamp(window?.event?.started_at) ??
    0;
  const fallbackEnd =
    toTimestamp(bounds.window_end) ??
    toTimestamp(bounds.post_window_end) ??
    toTimestamp(bounds.sustained_end) ??
    fallbackStart;
  const windowStartMs = fallbackStart;
  const windowEndMs = Math.max(fallbackStart, fallbackEnd);
  const availableStartMs =
    toTimestamp(bounds.available_start) ?? windowStartMs;
  const availableEndMs =
    toTimestamp(bounds.available_end) ?? windowEndMs;
  const startMs = clamp(
    availableStartMs,
    windowStartMs,
    windowEndMs,
  );
  const realEndMs = clamp(
    availableEndMs,
    startMs,
    windowEndMs,
  );
  return {
    startMs,
    endMs: realEndMs,
    windowStartMs,
    windowEndMs,
    availableStartMs,
    availableEndMs,
    postWindowPending: bounds.post_window_pending === true,
  };
}

function normalizeSpeed(speed) {
  return PLAYBACK_SPEEDS.includes(Number(speed))
    ? Number(speed)
    : DEFAULT_PLAYBACK_SPEED;
}

export function createPlaybackState(window, options = {}) {
  const range = playbackRange(window);
  const initialTimeMs = clamp(
    toTimestamp(options.initialTimeMs) ?? range.startMs,
    range.startMs,
    range.endMs,
  );
  return {
    timeMs: initialTimeMs,
    speed: normalizeSpeed(options.speed),
    playing:
      options.playing === true && initialTimeMs < range.endMs,
    range,
  };
}

export function seekPlayback(state, timeMs) {
  const nextTime = toTimestamp(timeMs);
  if (nextTime === null) {
    return { ...state, playing: false };
  }
  return {
    ...state,
    timeMs: clamp(nextTime, state.range.startMs, state.range.endMs),
    playing: false,
  };
}

export function setPlaybackSpeed(state, speed) {
  const parsed = Number(speed);
  if (!PLAYBACK_SPEEDS.includes(parsed)) {
    return state;
  }
  return { ...state, speed: parsed };
}

export function togglePlayback(state) {
  if (state.playing) {
    return { ...state, playing: false };
  }
  return {
    ...state,
    timeMs:
      state.timeMs >= state.range.endMs
        ? state.range.startMs
        : state.timeMs,
    playing: true,
  };
}

export function advancePlayback(state, elapsedMs) {
  const elapsed = Number(elapsedMs);
  if (!state.playing || !Number.isFinite(elapsed) || elapsed <= 0) {
    return { ...state };
  }
  const nextTime =
    state.timeMs + elapsed * state.speed;
  const clamped = clamp(
    nextTime,
    state.range.startMs,
    state.range.endMs,
  );
  return {
    ...state,
    timeMs: clamped,
    playing: clamped < state.range.endMs,
  };
}

function seriesKey(sample) {
  const labels = sample?.labels || {};
  const parts = [];
  for (const key of [
    "series",
    "scope",
    "database",
    "digest",
  ]) {
    if (labels[key] !== undefined && labels[key] !== "") {
      parts.push(`${key}=${labels[key]}`);
    }
  }
  return parts.join("|");
}

function isIntervalSample(sample) {
  return Boolean(sample?.start_at || sample?.end_at);
}

function gapContains(gap, cursorMs, inclusive = false) {
  const start = toTimestamp(gap?.start_at);
  const end = toTimestamp(gap?.end_at);
  if (start === null || end === null) {
    return false;
  }
  if (end === start) {
    return inclusive && cursorMs === start;
  }
  return inclusive
    ? cursorMs >= start && cursorMs <= end
    : cursorMs > start && cursorMs < end;
}

function sampleObservedAtCursor(sample, cursorMs) {
  if (isIntervalSample(sample)) {
    return (
      cursorMs >= sampleStartMs(sample) &&
      cursorMs <= sampleEndMs(sample)
    );
  }
  return toTimestamp(sample?.captured_at) === cursorMs;
}

function segmentContaining(track, cursorMs) {
  const segments = Array.isArray(track?.segments)
    ? track.segments
    : [];
  return (
    segments.find((segment) => {
      const start = toTimestamp(segment?.start_at);
      const end = toTimestamp(segment?.end_at);
      return (
        start !== null &&
        end !== null &&
        cursorMs >= start &&
        cursorMs <= end
      );
    }) || null
  );
}

export function projectTrack(track, cursorMs) {
  const gaps = Array.isArray(track?.gaps) ? track.gaps : [];
  const samples = Array.isArray(track?.samples)
    ? track.samples
    : [];
  const interiorGap = gaps.find((item) =>
    gapContains(item, cursorMs),
  );
  const boundaryGap =
    interiorGap ??
    gaps.find((item) => gapContains(item, cursorMs, true));
  if (
    boundaryGap &&
    (interiorGap ||
      !samples.some((sample) =>
        sampleObservedAtCursor(sample, cursorMs),
      ))
  ) {
    return {
      trackKey: track.key,
      cursorMs,
      state: "missing",
      reason: boundaryGap.reason || "sampling_gap",
      gap: boundaryGap,
      samples: [],
      values: {},
      primarySample: null,
    };
  }

  if (track?.state === "unavailable" || samples.length === 0) {
    return {
      trackKey: track?.key || "",
      cursorMs,
      state: "missing",
      reason: "evidence_unavailable",
      gap: null,
      samples: [],
      values: {},
      primarySample: null,
    };
  }

  const segment = segmentContaining(track, cursorMs);
  const segments = Array.isArray(track.segments) ? track.segments : [];
  if (segments.length > 0 && !segment) {
    return {
      trackKey: track.key,
      cursorMs,
      state: "missing",
      reason: "sample_missing",
      gap: null,
      samples: [],
      values: {},
      primarySample: null,
    };
  }

  const candidatesBySeries = new Map();
  for (const sample of samples) {
    if (
      segment &&
      sample.segment_id &&
      sample.segment_id !== segment.id
    ) {
      continue;
    }
    const start = sampleStartMs(sample);
    if (start > cursorMs) {
      continue;
    }
    if (isIntervalSample(sample) && cursorMs > sampleEndMs(sample)) {
      continue;
    }
    const key = seriesKey(sample);
    const existing = candidatesBySeries.get(key);
    if (!existing || start >= sampleStartMs(existing)) {
      candidatesBySeries.set(key, sample);
    }
  }

  let activeSamples = [...candidatesBySeries.values()].filter(
    (sample) => {
      if (segment) {
        return true;
      }
      return cursorMs <= sampleEndMs(sample);
    },
  );
  if (segment) {
    const pointEnds = activeSamples
      .filter((sample) => !isIntervalSample(sample))
      .map(sampleEndMs);
    if (pointEnds.length > 0) {
      const latestPointEnd = Math.max(...pointEnds);
      activeSamples = activeSamples.filter(
        (sample) =>
          isIntervalSample(sample) ||
          sampleEndMs(sample) === latestPointEnd,
      );
    }
  }
  if (activeSamples.length === 0) {
    return {
      trackKey: track.key,
      cursorMs,
      state: "missing",
      reason: "sample_missing",
      gap: null,
      samples: [],
      values: {},
      primarySample: null,
    };
  }

  const primarySample = activeSamples[0];
  return {
    trackKey: track.key,
    cursorMs,
    state: "ok",
    reason: "",
    gap: null,
    samples: activeSamples,
    values:
      activeSamples.length === 1
        ? { ...(primarySample.values || {}) }
        : {},
    primarySample,
  };
}

export function projectWindow(window, cursorMs) {
  const range = playbackRange(window);
  const numericCursor = toTimestamp(cursorMs) ?? range.startMs;
  const clampedCursor = clamp(
    numericCursor,
    range.startMs,
    range.endMs,
  );
  const tracks = {};
  const trackList = [];
  for (const track of window?.tracks || []) {
    const projection = projectTrack(track, clampedCursor);
    tracks[track.key] = projection;
    trackList.push(projection);
  }
  return {
    cursorMs: clampedCursor,
    range,
    tracks,
    trackList,
  };
}

const TRACK_PEAK_METRICS = {
  "resource.cpu": ["mysql_cores", "host_busy_cores", "other_process_cores"],
  "resource.capacity": ["mysql_utilization", "effective_cores"],
  "resource.attribution": [
    "sustained_cores",
    "process_total_cores",
    "background_cores",
  ],
  "workload.sql": ["completions_per_second", "rows_examined_per_second"],
  activity: ["active_executions", "waiting_executions"],
  wait: ["row_lock_current_waits", "transaction_lock_wait"],
  signal: ["threads_running", "threads_connected", "connection_refusal_delta"],
  "application.pool": ["pool_pending", "pool_timeout_delta", "pool_active"],
  "application.request": [
    "tomcat_busy_ratio",
    "http_average_latency_ms",
    "http_error_5xx_rate",
  ],
  "application.jvm": [
    "jvm_cpu_usage",
    "jvm_gc_pause_seconds_delta",
    "jvm_heap_used_bytes",
  ],
};

function metricCandidatesForTrack(track) {
  const configured = TRACK_PEAK_METRICS[track?.key];
  if (configured) {
    return configured.filter((metric) => {
      return (
        !track.units ||
        Object.prototype.hasOwnProperty.call(track.units, metric) ||
        (track.samples || []).some((sample) => {
          return Object.prototype.hasOwnProperty.call(
            sample?.values || {},
            metric,
          );
        })
      );
    });
  }
  return Object.keys(track?.units || {});
}

export function findPeakMoment(window) {
  const range = playbackRange(window);
  const tracks = Array.isArray(window?.tracks) ? window.tracks : [];
  const prioritized = [
    ...tracks.filter((track) => track.key === "resource.cpu"),
    ...tracks.filter((track) => track.key !== "resource.cpu"),
  ];
  for (const track of prioritized) {
    const metrics = metricCandidatesForTrack(track);
    for (const metric of metrics) {
      const samples = (track.samples || []).filter((sample) => {
        const timeMs = toTimestamp(sample?.captured_at);
        const value = Number(sample?.values?.[metric]);
        return (
          timeMs !== null &&
          timeMs >= range.startMs &&
          timeMs <= range.endMs &&
          Number.isFinite(value)
        );
      });
      if (samples.length === 0) {
        continue;
      }
      const landmark = samples.find((sample) =>
        (sample.landmark_reasons || []).includes(`peak:${metric}`),
      );
      let selected = landmark || null;
      let source = landmark ? "landmark" : "sample";
      if (!selected) {
        let peakValue = -Infinity;
        for (const sample of samples) {
          const value = Number(sample.values[metric]);
          if (value > peakValue) {
            peakValue = value;
            selected = sample;
          }
        }
      }
      if (!selected) {
        continue;
      }
      return {
        id: `peak:${track.key}:${metric}`,
        kind: "peak",
        timeMs: toTimestamp(selected.captured_at),
        label: `峰值 · ${track.label || track.key}`,
        detail: metric,
        trackKey: track.key,
        metric,
        value: Number(selected.values[metric]),
        sampleId: selected.id,
        source,
      };
    }
  }
  return null;
}

export const TIMELINE_KIND_LABELS = {
  observation_started: "观察开始",
  branch_started: "症状分支开始",
  sampling_tier_changed: "采样档位变化",
  branch_confirmed: "症状分支确认",
  event_confirmed: "事件确认",
  short_peak: "短峰观察",
  recovery_started: "开始恢复观察",
  recovery_interrupted: "恢复观察中断",
  branch_recovered: "症状分支恢复",
  event_recovered: "事件恢复",
};

export function timelineKindLabel(kind) {
  return TIMELINE_KIND_LABELS[kind] || kind || "时间线记录";
}

function inRange(timeMs, range) {
  return (
    timeMs !== null &&
    timeMs >= range.startMs &&
    timeMs <= range.endMs
  );
}

export function buildKeyMoments(window) {
  const range = playbackRange(window);
  const items = [];
  const add = (item) => {
    if (!inRange(item.timeMs, range)) {
      return;
    }
    items.push({
      ...item,
      label: item.label || timelineKindLabel(item.timelineKind),
    });
  };

  add({
    id: "boundary:available_start",
    kind: "boundary",
    boundary: "available_start",
    timeMs: range.startMs,
    label: "可回放起点",
  });

  const bounds = window?.bounds || {};
  const event = window?.event || {};
  const sustainedStart = toTimestamp(
    bounds.sustained_start ?? event.started_at,
  );
  if (sustainedStart !== null && sustainedStart > range.startMs) {
    add({
      id: "event:sustained_start",
      kind: "event",
      event: "sustained_start",
      timeMs: sustainedStart,
      label: "异常发生",
    });
  }

  for (const entry of window?.timeline || []) {
    const timeMs = toTimestamp(entry?.at);
    if (timeMs === null) {
      continue;
    }
    const reason = entry.reason ? ` · ${entry.reason}` : "";
    add({
      id: `timeline:${entry.sequence}:${entry.kind}`,
      kind: "timeline",
      timelineKind: entry.kind,
      timeMs,
      label: `${timelineKindLabel(entry.kind)}${reason}`,
      state: entry.state || "",
      reason: entry.reason || "",
      source: entry.source || "",
    });
  }

  const recoveredAt = toTimestamp(event.recovered_at);
  if (recoveredAt !== null) {
    add({
      id: "event:recovered",
      kind: "event",
      event: "recovered",
      timeMs: recoveredAt,
      label: "事件恢复",
    });
  }

  for (const track of window?.tracks || []) {
    for (const gap of track.gaps || []) {
      const timeMs = toTimestamp(gap.start_at);
      if (timeMs === null) {
        continue;
      }
      add({
        id: `gap:${track.key}:${gap.start_at}:${gap.reason}`,
        kind: "gap",
        trackKey: track.key,
        gapReason: gap.reason || "",
        timeMs,
        label: `${track.label || track.key} · 缺样`,
      });
    }
    for (const sample of track.samples || []) {
      const timeMs = toTimestamp(sample.captured_at);
      if (timeMs === null) {
        continue;
      }
      for (const reason of sample.landmark_reasons || []) {
        if (reason.startsWith("peak:")) {
          continue;
        }
        let detail = reason;
        if (reason.startsWith("change:")) {
          detail = `${reason.slice("change:".length)} 变化`;
        } else if (reason === "segment_change") {
          detail = "分段变化";
        } else if (reason === "quality_change") {
          detail = "质量变化";
        }
        add({
          id: `landmark:${track.key}:${sample.id}:${reason}`,
          kind: "landmark",
          trackKey: track.key,
          landmark: reason,
          timeMs,
          label: `${track.label || track.key} · ${detail}`,
        });
      }
    }
  }

  for (const marker of window?.joint?.markers || []) {
    const timeMs = toTimestamp(marker?.at);
    if (timeMs === null) {
      continue;
    }
    const kindLabel = jointMarkerKindLabel(marker.kind);
    const codeLabel = marker.code
      ? jointEvidenceLabel(marker.code)
      : "";
    add({
      id: `joint:${marker.id || `${marker.kind}:${marker.at}`}`,
      kind: "joint",
      jointMarker: marker,
      timeMs,
      label: codeLabel ? `${kindLabel} · ${codeLabel}` : kindLabel,
      detail: marker.side || "",
    });
  }

  const peak = findPeakMoment(window);
  if (peak) {
    add({ ...peak });
  }

  add({
    id: "boundary:available_end",
    kind: "boundary",
    boundary: "available_end",
    timeMs: range.endMs,
    label: range.postWindowPending
      ? "后窗待补齐 · 当前可用边界"
      : range.endMs < range.windowEndMs
        ? "当前可用边界"
        : "现场结束",
  });

  const priority = {
    boundary: 0,
    event: 1,
    peak: 2,
    joint: 2,
    timeline: 3,
    gap: 4,
    landmark: 5,
  };
  const seen = new Set();
  return items
    .sort((left, right) => {
      if (left.timeMs !== right.timeMs) {
        return left.timeMs - right.timeMs;
      }
      return (priority[left.kind] ?? 9) - (priority[right.kind] ?? 9);
    })
    .filter((item) => {
      const key = `${item.id}|${item.timeMs}`;
      if (seen.has(key)) {
        return false;
      }
      seen.add(key);
      return true;
    });
}

function sanitizeSelected(value) {
  if (typeof value !== "string") {
    return "";
  }
  const selected = value.trim();
  if (
    selected.length === 0 ||
    selected.length > 512 ||
    /[\u0000-\u001f\u007f]/.test(selected)
  ) {
    return "";
  }
  return selected;
}

function parseQueryTime(value) {
  if (typeof value !== "string") {
    return null;
  }
  return toTimestamp(value.trim());
}

export function readReplayLocation(search, window) {
  const params = new URLSearchParams(search || "");
  let timeMs = parseQueryTime(params.get("t"));
  if (timeMs !== null && window) {
    const range = playbackRange(window);
    timeMs = clamp(timeMs, range.startMs, range.endMs);
  }
  return {
    timeMs,
    selected: sanitizeSelected(params.get("selected")),
  };
}

export function initialReplayTime(window, search = "") {
  const location = readReplayLocation(search, window);
  if (location.timeMs !== null) {
    return location.timeMs;
  }
  const peak = findPeakMoment(window);
  if (peak) {
    return peak.timeMs;
  }
  const range = playbackRange(window);
  const fallback =
    toTimestamp(window?.event?.confirmed_at) ??
    toTimestamp(window?.event?.started_at) ??
    range.startMs;
  return clamp(fallback, range.startMs, range.endMs);
}

export function buildReplaySearch({ timeMs, selected } = {}) {
  const params = new URLSearchParams();
  const timestamp = toTimestamp(timeMs);
  if (timestamp !== null) {
    params.set("t", new Date(timestamp).toISOString());
  }
  const safeSelected = sanitizeSelected(selected);
  if (safeSelected) {
    params.set("selected", safeSelected);
  }
  const query = params.toString();
  return query ? `?${query}` : "";
}

export function buildDiagnosticPath(eventId, context = {}) {
  return `/events/${encodeURIComponent(eventId)}${buildReplaySearch(context)}`;
}

export function buildReplayPath(eventId, context = {}) {
  return `/events/${encodeURIComponent(eventId)}/replay${buildReplaySearch(context)}`;
}

export function sqlSelectionKey(sample) {
  const labels = sample?.labels || {};
  const digest = labels.digest || "";
  if (!digest) {
    return sanitizeSelected(sample?.id || "");
  }
  return sanitizeSelected(
    `${labels.scope || ""}|${labels.database || ""}|${digest}`,
  );
}

export function selectSqlSample(samples, selectedKey) {
  const key = sanitizeSelected(selectedKey);
  if (!key) {
    return null;
  }
  return (
    (samples || []).find(
      (sample) => sqlSelectionKey(sample) === key,
    ) || null
  );
}
