<script setup>
import { computed } from "vue";

import {
  formatClock,
  formatDateTime,
  formatMetric,
  gapReasonLabel,
  provenanceLabel,
  unitLabel,
} from "../replay/presentation";

const props = defineProps({
  track: {
    type: Object,
    required: true,
  },
  projection: {
    type: Object,
    required: true,
  },
  range: {
    type: Object,
    required: true,
  },
  sustainedStartMs: {
    type: Number,
    default: null,
  },
  sustainedEndMs: {
    type: Number,
    default: null,
  },
});

const width = 1000;
const height = 100;
const paddingY = 12;

const trackConfigs = {
  "resource.cpu": {
    metric: "mysql_cores",
    label: "MySQL 消耗",
    secondary: ["host_busy_cores", "logical_cpus"],
  },
  "resource.capacity": {
    metric: "mysql_utilization",
    label: "容量使用率",
    secondary: ["effective_cores", "throttled_periods_delta"],
  },
  "resource.attribution": {
    metric: "sustained_cores",
    label: "持续执行 CPU",
    secondary: ["background_cores", "unattributed_cores"],
  },
  "workload.sql": {
    metric: "completions_per_second",
    label: "每秒完成",
    secondary: [],
  },
  activity: {
    metric: "active_executions",
    label: "活跃 / 等待",
    secondary: ["waiting_executions"],
  },
  wait: {
    metric: "row_lock_current_waits",
    label: "行锁等待",
    secondary: ["transaction_lock_wait", "metadata_pending"],
  },
  signal: {
    metric: "threads_running",
    label: "运行连接",
    secondary: [
      "threads_connected",
      "connection_refusal_delta",
      "innodb_log_waits_delta",
    ],
  },
  "application.pool": {
    metric: "pool_pending",
    label: "等待取连接",
    secondary: [
      "pool_active",
      "pool_timeout_delta",
      "pool_idle",
      "pool_max",
    ],
  },
  "application.request": {
    metric: "tomcat_busy_ratio",
    label: "线程占用率",
    secondary: [
      "http_completed_delta",
      "http_average_latency_ms",
      "http_error_5xx_rate",
    ],
  },
  "application.jvm": {
    metric: "jvm_cpu_usage",
    label: "应用 CPU",
    secondary: [
      "jvm_heap_used_bytes",
      "jvm_gc_pause_seconds_delta",
      "jvm_gc_pause_count_delta",
    ],
  },
};

function finite(value) {
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}

function clamp(value, minimum, maximum) {
  return Math.max(minimum, Math.min(maximum, value));
}

function parseTime(value) {
  const parsed = Date.parse(value);
  return Number.isNaN(parsed) ? null : parsed;
}

function availableMetrics(track) {
  const metrics = new Set(Object.keys(track?.units || {}));
  for (const sample of track?.samples || []) {
    for (const key of Object.keys(sample?.values || {})) {
      metrics.add(key);
    }
  }
  return metrics;
}

function chooseMetric(track) {
  const config = trackConfigs[track?.key] || {};
  const metrics = availableMetrics(track);
  if (config.metric && metrics.has(config.metric)) {
    return config.metric;
  }
  return [...metrics][0] || config.metric || "";
}

const metric = computed(() => chooseMetric(props.track));
const metricConfig = computed(
  () => trackConfigs[props.track?.key] || {},
);
const unit = computed(() => {
  if (props.track?.units?.[metric.value]) {
    return props.track.units[metric.value];
  }
  if (metric.value === "mysql_utilization" || metric.value === "explained_ratio") {
    return "ratio";
  }
  return "";
});
const metricLabel = computed(
  () => metricConfig.value.label || props.track?.label || metric.value,
);
const secondaryMetrics = computed(() =>
  (metricConfig.value.secondary || []).filter((name) => {
    return (props.track?.units || {})[name] !== undefined;
  }),
);

const primarySample = computed(() => props.projection?.primarySample || null);
const activeSamples = computed(() =>
  Array.isArray(props.projection?.samples)
    ? props.projection.samples
    : [],
);
const primarySummary = computed(() => {
  if (activeSamples.value.length !== 1) {
    return null;
  }
  return (
    primarySample.value?.summaries?.[metric.value] || null
  );
});

const valueText = computed(() => {
  if (props.projection?.state !== "ok") {
    return "缺样";
  }
  if (activeSamples.value.length > 1) {
    return `${activeSamples.value.length} 条样本`;
  }
  const summary = primarySummary.value;
  if (summary) {
    return `均值 ${formatMetric(summary.average, unit.value)}`;
  }
  const value = finite(primarySample.value?.values?.[metric.value]);
  if (value === null) {
    return "—";
  }
  return formatMetric(value, unit.value);
});

const detailText = computed(() => {
  if (props.projection?.state !== "ok") {
    return gapReasonLabel(props.projection?.reason);
  }
  if (activeSamples.value.length > 1) {
    return `单位 ${unitLabel(unit.value) || "按各指标声明"}`;
  }
  const sample = primarySample.value;
  const parts = [];
  const summary = primarySummary.value;
  if (summary) {
    parts.push(
      `范围 ${formatMetric(summary.min, unit.value)}–${formatMetric(summary.max, unit.value)}`,
    );
    parts.push(`末值 ${formatMetric(summary.last, unit.value)}`);
  } else {
    for (const name of secondaryMetrics.value) {
      const value = finite(sample?.values?.[name]);
      if (value === null) {
        continue;
      }
      const secondaryUnit = props.track?.units?.[name] || "";
      const labelMap = {
        waiting_executions: "等待",
        threads_connected: "连接",
        connection_refusal_delta: "拒绝增量",
        innodb_log_waits_delta: "I/O 日志等待",
        innodb_buffer_pool_wait_free_delta: "I/O 缓冲池等待",
        innodb_data_read_delta: "I/O 读取",
        innodb_data_written_delta: "I/O 写入",
        logical_cpus: "逻辑核",
        host_busy_cores: "主机忙核",
        effective_cores: "可用容量",
        transaction_lock_wait: "锁等待事务",
        metadata_pending: "元数据等待",
        background_cores: "后台",
        unattributed_cores: "未归因",
        throttled_periods_delta: "限流周期",
        pool_active: "已借",
        pool_idle: "空闲",
        pool_max: "上限",
        pool_timeout_delta: "取连接超时增量",
        http_completed_delta: "HTTP 完成",
        http_average_latency_ms: "HTTP 平均耗时",
        http_error_5xx_rate: "HTTP 5xx 比例",
        jvm_heap_used_bytes: "堆使用",
        jvm_gc_pause_seconds_delta: "GC 暂停增量",
        jvm_gc_pause_count_delta: "GC 次数增量",
      };
      const label = labelMap[name] || name;
      parts.push(`${label} ${formatMetric(value, secondaryUnit)}`);
    }
  }
  return parts.join(" · ");
});

const provenanceText = computed(() => {
  if (props.projection?.state !== "ok") {
    return "无样本";
  }
  if (activeSamples.value.length > 1) {
    const labels = new Set(
      activeSamples.value.map((sample) => provenanceLabel(sample)),
    );
    if (labels.size === 1) {
      return [...labels][0];
    }
    return "多系列样本";
  }
  const sample = primarySample.value;
  const label = provenanceLabel(sample);
  const rawCount = Number(sample?.raw_sample_count);
  if (
    (sample?.downsampled || sample?.aggregation === "bucket_summary") &&
    Number.isFinite(rawCount) &&
    rawCount > 1
  ) {
    return `${label} · ${rawCount} 原始样本`;
  }
  return label;
});

const captureText = computed(() => {
  if (props.projection?.state !== "ok") {
    return "游标处无可用样本";
  }
  if (activeSamples.value.length > 1) {
    return `游标 ${formatClock(props.projection.cursorMs)}`;
  }
  const sample = primarySample.value;
  return `采集 ${formatClock(sample?.captured_at)}`;
});

const captureTitle = computed(() => {
  const sample = primarySample.value;
  if (!sample) {
    return "";
  }
  const captured = formatDateTime(sample.captured_at);
  if (sample.start_at && sample.end_at) {
    return `采集时间 ${captured}；区间 ${formatDateTime(sample.start_at)} — ${formatDateTime(sample.end_at)}`;
  }
  return `采集时间 ${captured}`;
});

function sampleTimeMs(sample) {
  return (
    parseTime(sample?.captured_at) ??
    parseTime(sample?.end_at) ??
    parseTime(sample?.start_at) ??
    props.range.startMs
  );
}

function sampleStartMs(sample) {
  return (
    parseTime(sample?.start_at) ??
    parseTime(sample?.captured_at) ??
    props.range.startMs
  );
}

function sampleEndMs(sample) {
  return (
    parseTime(sample?.end_at) ??
    parseTime(sample?.captured_at) ??
    sampleStartMs(sample)
  );
}

function timeToX(timeMs) {
  const span = props.range.endMs - props.range.startMs;
  if (!(span > 0)) {
    return 0;
  }
  return clamp(((timeMs - props.range.startMs) / span) * width, 0, width);
}

function seriesKey(sample) {
  const labels = sample?.labels || {};
  const keys = [
    "series",
    "scope",
    "database",
    "digest",
    "connection_refusal_state",
  ];
  const parts = keys
    .filter((key) => labels[key] !== undefined && labels[key] !== "")
    .map((key) => `${key}=${labels[key]}`);
  return parts.join("|") || "__default";
}

const finiteSamples = computed(() => {
  return (props.track?.samples || [])
    .map((sample) => {
      const value = finite(sample?.values?.[metric.value]);
      if (value === null) {
        return null;
      }
      return { sample, value, timeMs: sampleTimeMs(sample) };
    })
    .filter(Boolean)
    .filter(
      ({ timeMs }) =>
        timeMs >= props.range.startMs &&
        timeMs <= props.range.endMs,
    );
});

const scale = computed(() => {
  let maximum = 0;
  for (const entry of finiteSamples.value) {
    maximum = Math.max(maximum, entry.value);
    const summary = entry.sample?.summaries?.[metric.value];
    if (summary) {
      maximum = Math.max(maximum, finite(summary.max) ?? maximum);
    }
  }
  if (!(maximum > 0)) {
    maximum = 1;
  }
  if (unit.value === "ratio" && maximum <= 1) {
    return {
      min: 0,
      max: 1,
    };
  }
  return {
    min: 0,
    max: maximum * 1.12,
  };
});

function valueToY(value) {
  const span = scale.value.max - scale.value.min;
  if (!(span > 0)) {
    return height - paddingY;
  }
  const normalized = clamp((value - scale.value.min) / span, 0, 1);
  return height - paddingY - normalized * (height - paddingY * 2);
}

function gapBetween(leftSample, rightSample) {
  const leftTime = sampleTimeMs(leftSample);
  const rightTime = sampleStartMs(rightSample);
  return (props.track?.gaps || []).some((gap) => {
    const gapStart = parseTime(gap?.start_at);
    const gapEnd = parseTime(gap?.end_at);
    if (gapStart === null || gapEnd === null) {
      return false;
    }
    return gapEnd > leftTime && gapStart < rightTime;
  });
}

const plottedSeries = computed(() => {
  const groups = new Map();
  const samples = [...finiteSamples.value].sort((left, right) => {
    return left.timeMs - right.timeMs;
  });
  for (const entry of samples) {
    const key = seriesKey(entry.sample);
    if (!groups.has(key)) {
      groups.set(key, []);
    }
    groups.get(key).push(entry);
  }
  return [...groups.entries()].map(([key, entries], seriesIndex) => {
    const chunks = [];
    let current = [];
    let previous = null;
    for (const entry of entries) {
      const breaks =
        previous &&
        (previous.sample?.segment_id !== entry.sample?.segment_id ||
          gapBetween(previous.sample, entry.sample));
      if (breaks && current.length > 0) {
        chunks.push(current);
        current = [];
      }
      current.push({
        x: timeToX(entry.timeMs),
        y: valueToY(entry.value),
      });
      previous = entry;
    }
    if (current.length > 0) {
      chunks.push(current);
    }
    return {
      key,
      seriesIndex,
      chunks: chunks.map((chunk) => ({
        points: chunk
          .map((point) => `${point.x.toFixed(1)},${point.y.toFixed(1)}`)
          .join(" "),
        markers: chunk,
      })),
    };
  });
});

const bucketRanges = computed(() => {
  return finiteSamples.value
    .map(({ sample, value }) => {
      const summary = sample?.summaries?.[metric.value];
      if (!summary) {
        return null;
      }
      const minimum = finite(summary.min);
      const maximum = finite(summary.max);
      const startAt = sampleStartMs(sample);
      const endAt = sampleEndMs(sample);
      if (minimum === null || maximum === null) {
        return null;
      }
      const x = timeToX(startAt);
      const x2 = Math.max(timeToX(endAt), x + 1);
      const y1 = valueToY(maximum);
      const y2 = valueToY(minimum);
      return {
        x,
        width: Math.max(1, x2 - x),
        y: Math.min(y1, y2),
        height: Math.max(1, Math.abs(y2 - y1)),
        value,
      };
    })
    .filter(Boolean);
});

const gapBands = computed(() => {
  return (props.track?.gaps || [])
    .map((gap, index) => {
      const start = parseTime(gap?.start_at);
      const end = parseTime(gap?.end_at);
      if (start === null || end === null) {
        return null;
      }
      const clippedStart = clamp(
        start,
        props.range.startMs,
        props.range.endMs,
      );
      const clippedEnd = clamp(
        end,
        props.range.startMs,
        props.range.endMs,
      );
      if (clippedEnd < clippedStart) {
        return null;
      }
      const x = timeToX(clippedStart);
      const x2 = timeToX(clippedEnd);
      return {
        id: `${gap.source || "gap"}-${gap.reason || ""}-${index}`,
        x,
        width: Math.max(0, x2 - x),
        line: x2 <= x,
        reason: gapReasonLabel(gap.reason),
      };
    })
    .filter(Boolean);
});

const sustainedBand = computed(() => {
  if (
    props.sustainedStartMs === null ||
    props.sustainedEndMs === null
  ) {
    return null;
  }
  const start = clamp(
    props.sustainedStartMs,
    props.range.startMs,
    props.range.endMs,
  );
  const end = clamp(
    props.sustainedEndMs,
    props.range.startMs,
    props.range.endMs,
  );
  if (!(end > start)) {
    return null;
  }
  const x = timeToX(start);
  const x2 = timeToX(end);
  return { x, width: Math.max(1, x2 - x) };
});

const cursorX = computed(() =>
  timeToX(props.projection?.cursorMs ?? props.range.startMs),
);
const showPointMarkers = computed(
  () => finiteSamples.value.length > 0 && finiteSamples.value.length <= 320,
);
const scaleLabel = computed(() =>
  formatMetric(scale.value.max, unit.value),
);
</script>

<template>
  <section
    class="track-lane"
    :class="{
      'is-missing': projection.state !== 'ok',
      'is-unavailable': track.state === 'unavailable',
    }"
    :aria-label="`${track.label} 轨道`"
  >
    <header class="lane-head">
      <div class="lane-title">
        <small>{{ track.label }}</small>
        <span class="lane-metric-name">{{ metricLabel }}</span>
      </div>
      <strong>{{ valueText }}</strong>
      <p v-if="detailText" class="lane-detail">{{ detailText }}</p>
      <div class="lane-meta">
        <span
          class="provenance-chip"
          :class="{
            'is-window':
              primarySample?.provenance === 'window_statistic',
            'is-downsampled':
              primarySample?.downsampled ||
              primarySample?.provenance === 'downsampled_statistic',
          }"
        >
          {{ provenanceText }}
        </span>
        <span :title="captureTitle">{{ captureText }}</span>
      </div>
    </header>

    <div class="lane-plot" :title="captureTitle">
      <span class="lane-scale">{{ scaleLabel }}</span>
      <svg
        :viewBox="`0 0 ${width} ${height}`"
        preserveAspectRatio="none"
        aria-hidden="true"
      >
        <line
          v-for="lineY in [12, 37.3, 62.7, 88]"
          :key="lineY"
          class="grid-line"
          x1="0"
          :y1="lineY"
          :x2="width"
          :y2="lineY"
        />

        <rect
          v-if="sustainedBand"
          class="sustained-band"
          :x="sustainedBand.x"
          y="0"
          :width="sustainedBand.width"
          :height="height"
        />

        <template v-for="gap in gapBands" :key="gap.id">
          <rect
            v-if="!gap.line"
            class="gap-band"
            :x="gap.x"
            y="0"
            :width="gap.width"
            :height="height"
          >
            <title>{{ gap.reason }}</title>
          </rect>
          <line
            v-else
            class="gap-mark"
            :x1="gap.x"
            y1="0"
            :x2="gap.x"
            :y2="height"
          >
            <title>{{ gap.reason }}</title>
          </line>
        </template>

        <rect
          v-for="(bucket, index) in bucketRanges"
          :key="`bucket-${index}`"
          class="bucket-range"
          :x="bucket.x"
          :y="bucket.y"
          :width="bucket.width"
          :height="bucket.height"
        />

        <g
          v-for="series in plottedSeries"
          :key="series.key"
          :class="`series-${series.seriesIndex % 6}`"
        >
          <template
            v-for="(chunk, chunkIndex) in series.chunks"
            :key="`${series.key}-${chunkIndex}`"
          >
            <polyline
              v-if="chunk.markers.length > 1"
              class="track-line"
              :points="chunk.points"
            />
            <circle
              v-if="showPointMarkers"
              v-for="(point, pointIndex) in chunk.markers"
              :key="pointIndex"
              class="track-point"
              :cx="point.x"
              :cy="point.y"
              r="2.2"
            />
          </template>
        </g>

        <line
          class="track-cursor"
          :class="{ 'is-missing': projection.state !== 'ok' }"
          :x1="cursorX"
          y1="0"
          :x2="cursorX"
          :y2="height"
        />
      </svg>

      <div
        v-if="finiteSamples.length === 0"
        class="lane-empty"
      >
        {{ track.state === "unavailable" ? "轨道不可用" : "无可见样本" }}
      </div>
    </div>
  </section>
</template>

<style scoped>
.track-lane {
  min-height: 108px;
  display: grid;
  grid-template-columns: minmax(156px, 196px) minmax(0, 1fr);
  gap: 14px;
  align-items: center;
  padding: 10px 0;
  border-bottom: 1px solid var(--line);
}

.lane-head {
  min-width: 0;
  display: grid;
  gap: 3px;
}

.lane-title {
  min-width: 0;
  display: grid;
  gap: 1px;
}

.lane-title small,
.lane-metric-name {
  overflow-wrap: anywhere;
}

.lane-title small {
  color: var(--muted);
  font-size: 11px;
}

.lane-metric-name {
  color: var(--ink-soft);
  font-size: 12px;
  font-weight: 600;
}

.lane-head strong {
  color: var(--ink);
  font-family: var(--mono);
  font-size: 19px;
  font-weight: 620;
  line-height: 1.25;
  overflow-wrap: anywhere;
}

.lane-detail {
  color: var(--ink-soft);
  font-size: 10px;
  line-height: 1.35;
  overflow-wrap: anywhere;
}

.lane-meta {
  min-width: 0;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 3px 6px;
  color: var(--muted);
  font-family: var(--mono);
  font-size: 10px;
}

.lane-meta > span:last-child {
  overflow-wrap: anywhere;
}

.provenance-chip {
  display: inline-flex;
  align-items: center;
  min-height: 18px;
  padding: 0 5px;
  border: 1px solid var(--line-strong);
  border-radius: 4px;
  color: var(--ink-soft);
  font-family: inherit;
  font-size: 9px;
  white-space: nowrap;
}

.provenance-chip.is-window {
  border-color: rgb(116 163 255 / 42%);
  color: #a9c6ff;
}

.provenance-chip.is-downsampled {
  border-color: rgb(227 163 93 / 46%);
  color: var(--amber);
}

.is-missing .lane-head strong {
  color: var(--amber);
}

.is-unavailable .lane-head strong {
  color: var(--muted);
}

.lane-plot {
  position: relative;
  height: 88px;
  min-width: 0;
  border-left: 1px solid var(--line);
  background: rgb(8 16 26 / 34%);
}

.lane-plot svg {
  width: 100%;
  height: 100%;
  display: block;
}

.lane-scale {
  position: absolute;
  top: 5px;
  right: 7px;
  z-index: 1;
  color: var(--muted);
  font-family: var(--mono);
  font-size: 9px;
  pointer-events: none;
}

.grid-line {
  stroke: var(--line);
  stroke-width: 1;
  stroke-dasharray: 4 4;
  vector-effect: non-scaling-stroke;
}

.sustained-band {
  fill: rgb(227 163 93 / 7%);
}

.gap-band {
  fill: rgb(227 163 93 / 12%);
  stroke: rgb(227 163 93 / 35%);
  stroke-width: 1;
  stroke-dasharray: 3 3;
  vector-effect: non-scaling-stroke;
}

.gap-mark {
  stroke: var(--amber);
  stroke-width: 1;
  stroke-dasharray: 3 3;
  vector-effect: non-scaling-stroke;
}

.bucket-range {
  fill: rgb(70 207 179 / 22%);
  stroke: rgb(70 207 179 / 55%);
  stroke-width: 1;
  vector-effect: non-scaling-stroke;
}

.track-line {
  fill: none;
  stroke: var(--blue);
  stroke-width: 2;
  stroke-linejoin: round;
  stroke-linecap: round;
  vector-effect: non-scaling-stroke;
}

.track-point {
  fill: currentColor;
  stroke: var(--canvas-deep);
  stroke-width: 1;
  vector-effect: non-scaling-stroke;
}

.series-0 {
  color: #74a3ff;
}

.series-0 .track-line {
  stroke: #74a3ff;
}

.series-1 {
  color: #46cfb3;
}

.series-1 .track-line {
  stroke: #46cfb3;
}

.series-2 {
  color: #e3a35d;
}

.series-2 .track-line {
  stroke: #e3a35d;
}

.series-3 {
  color: #f07b7b;
}

.series-3 .track-line {
  stroke: #f07b7b;
}

.series-4 {
  color: #a9b9cd;
}

.series-4 .track-line {
  stroke: #a9b9cd;
}

.series-5 {
  color: #6fc7e8;
}

.series-5 .track-line {
  stroke: #6fc7e8;
}

.track-cursor {
  stroke: var(--blue);
  stroke-width: 1.5;
  vector-effect: non-scaling-stroke;
}

.track-cursor.is-missing {
  stroke: var(--amber);
  stroke-dasharray: 4 3;
}

.lane-empty {
  position: absolute;
  inset: 0;
  display: grid;
  place-items: center;
  color: var(--muted);
  font-size: 11px;
  pointer-events: none;
}

@media (max-width: 720px) {
  .track-lane {
    grid-template-columns: minmax(108px, 132px) minmax(0, 1fr);
    gap: 9px;
    min-height: 104px;
  }

  .lane-head strong {
    font-size: 16px;
  }

  .lane-detail {
    display: none;
  }

  .lane-meta {
    font-size: 9px;
  }

  .lane-plot {
    height: 82px;
  }
}

@media (max-width: 420px) {
  .track-lane {
    grid-template-columns: minmax(92px, 110px) minmax(0, 1fr);
    gap: 7px;
  }

  .lane-title small {
    font-size: 10px;
  }

  .lane-metric-name {
    font-size: 11px;
  }

  .lane-head strong {
    font-size: 14px;
  }
}
</style>
