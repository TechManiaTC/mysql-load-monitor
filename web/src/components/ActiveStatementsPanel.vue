<script setup>
import { computed, nextTick, onBeforeUnmount, onMounted, ref } from "vue";
import {
  Activity,
  CircleAlert,
  Clock3,
  Database,
  RefreshCw,
  ShieldAlert,
  Timer,
  X,
} from "@lucide/vue";

defineOptions({ inheritAttrs: false });

const props = defineProps({
  instance: {
    type: Object,
    required: true,
  },
  snapshot: {
    type: Object,
    default: null,
  },
  loading: {
    type: Boolean,
    default: false,
  },
  error: {
    type: String,
    default: "",
  },
});

const emit = defineEmits(["close", "retry"]);

const closeButton = ref(null);
const scopeDefinitions = [
  { key: "target_database", label: "目标库", className: "scope-target" },
  { key: "other_database", label: "其他库", className: "scope-other" },
  { key: "unknown", label: "未知范围", className: "scope-unknown" },
];
const waitLabels = {
  waiting: "等待中",
  not_waiting: "执行中",
  unknown: "等待状态未知",
};
const mappingLabels = {
  confirmed: "映射已确认",
  no_tid: "缺少线程映射",
  incomplete: "映射不完整",
  drift: "映射漂移",
};
const sourceReasonLabels = {
  no_source_comment: "无来源注释",
  non_header_comment: "非头部注释未采用",
  duplicate_comment: "重复注释未采用",
  malformed_comment: "注释格式不符",
  unsupported_source: "来源类型不支持",
  truncated_sql: "SQL 文本被截断",
  dynamic_route: "动态路径未采用",
  unsafe_source_value: "来源值不安全",
  missing_sql_text: "缺少 SQL 文本",
  source_conflict: "来源证据冲突",
  source_not_observed: "未观察到来源样本",
};

const statements = computed(() =>
  Array.isArray(props.snapshot?.statements) ? props.snapshot.statements : [],
);
const snapshotState = computed(() => props.snapshot?.state || "unavailable");
const isStale = computed(
  () =>
    props.snapshot?.freshness === "stale" ||
    snapshotState.value === "stale",
);
const snapshotLabel = computed(() =>
  formatDateTime(props.snapshot?.snapshot_at),
);
const freshnessLabel = computed(() => {
  switch (props.snapshot?.freshness) {
    case "fresh":
      return "新鲜";
    case "stale":
      return "旧快照";
    default:
      return "不可用";
  }
});
const scopeSummary = computed(() =>
  scopeDefinitions.map((definition) => ({
    ...definition,
    count: statements.value.filter(
      (statement) => normalizeScope(statement.scope) === definition.key,
    ).length,
  })),
);
const scopeGroups = computed(() =>
  scopeDefinitions
    .map((definition) => ({
      ...definition,
      items: statements.value.filter(
        (statement) => normalizeScope(statement.scope) === definition.key,
      ),
    }))
    .filter((group) => group.items.length > 0),
);

function normalizeScope(value) {
  return value === "target_database" || value === "other_database"
    ? value
    : "unknown";
}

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

function formatDuration(nanoseconds) {
  if (nanoseconds === null || nanoseconds === undefined) {
    return "—";
  }
  const value = Number(nanoseconds);
  if (!Number.isFinite(value) || value < 0) {
    return "—";
  }
  const milliseconds = value / 1_000_000;
  if (milliseconds < 1000) {
    return `${Math.round(milliseconds)} ms`;
  }
  const seconds = milliseconds / 1000;
  if (seconds < 60) {
    return `${seconds.toFixed(seconds < 10 ? 2 : 1)} s`;
  }
  const totalSeconds = Math.floor(seconds);
  const minutes = Math.floor(totalSeconds / 60);
  if (minutes < 60) {
    return `${minutes}m ${totalSeconds % 60}s`;
  }
  const hours = Math.floor(minutes / 60);
  return `${hours}h ${minutes % 60}m`;
}

function waitLabel(value) {
  return waitLabels[value] || waitLabels.unknown;
}

function mappingLabel(value) {
  return mappingLabels[value] || "映射未确认";
}

function sourceKindLabel(value) {
  switch (value) {
    case "http":
      return "HTTP";
    case "task":
      return "定时任务";
    default:
      return "未知来源";
  }
}

function sourceReasonText(source) {
  const reasons = Array.isArray(source?.unknown_reasons)
    ? source.unknown_reasons
    : [];
  if (reasons.length === 0) {
    return "来源未知";
  }
  return reasons
    .map((reason) => sourceReasonLabels[reason] || "来源未知")
    .join(" · ");
}

function closeOnEscape(event) {
  if (event.key === "Escape") {
    emit("close");
  }
}

onMounted(() => {
  window.addEventListener("keydown", closeOnEscape);
  void nextTick(() => closeButton.value?.focus());
});

onBeforeUnmount(() => {
  window.removeEventListener("keydown", closeOnEscape);
});
</script>

<template>
  <div class="active-backdrop" @click.self="emit('close')">
    <aside
      v-bind="$attrs"
      class="active-drawer"
      role="dialog"
      aria-modal="true"
      aria-labelledby="active-statements-title"
    >
      <header class="active-header">
        <div class="active-heading">
          <p class="active-eyebrow">
            <Activity :size="14" aria-hidden="true" />
            当前现场
          </p>
          <h2 id="active-statements-title">活跃语句</h2>
          <div class="active-instance">
            <Database :size="15" aria-hidden="true" />
            <strong>{{ instance.alias }}</strong>
            <span>编号 {{ instance.instance_number }}</span>
            <span>
              目标库 <code>{{ instance.target_database }}</code>
            </span>
          </div>
        </div>
        <div class="active-header-actions">
          <button
            class="icon-button"
            type="button"
            aria-label="刷新活跃语句"
            title="刷新活跃语句"
            :disabled="loading"
            @click="emit('retry')"
          >
            <RefreshCw
              :class="{ spin: loading }"
              :size="17"
              aria-hidden="true"
            />
          </button>
          <button
            ref="closeButton"
            class="icon-button"
            type="button"
            aria-label="关闭活跃语句"
            title="关闭"
            @click="emit('close')"
          >
            <X :size="18" aria-hidden="true" />
          </button>
        </div>
      </header>

      <div class="active-status-bar">
        <span
          class="freshness-badge"
          :class="{
            'is-fresh': snapshot?.freshness === 'fresh',
            'is-stale': snapshot?.freshness === 'stale',
          }"
        >
          {{ freshnessLabel }}
        </span>
        <span v-if="snapshot?.disconnected" class="disconnect-badge">
          <ShieldAlert :size="13" aria-hidden="true" />
          采集端失联
        </span>
        <span class="snapshot-time">
          <Clock3 :size="14" aria-hidden="true" />
          采集快照
          <time v-if="snapshot?.snapshot_at" :datetime="snapshot.snapshot_at">
            {{ snapshotLabel }}
          </time>
          <span v-else>—</span>
        </span>
      </div>

      <div class="active-body">
        <div v-if="error" class="active-error" role="alert">
          <CircleAlert :size="18" aria-hidden="true" />
          <div>
            <strong>{{ error }}</strong>
            <button class="secondary-action" type="button" @click="emit('retry')">
              <RefreshCw :size="14" aria-hidden="true" />
              重新读取
            </button>
          </div>
        </div>

        <div v-if="loading && !snapshot" class="active-state" aria-live="polite">
          <RefreshCw class="spin" :size="20" aria-hidden="true" />
          <p>正在读取活跃语句</p>
        </div>

        <template v-else-if="snapshot">
          <div v-if="isStale" class="stale-notice" role="status">
            <CircleAlert :size="18" aria-hidden="true" />
            <div>
              <strong>旧快照，已停止计时</strong>
              <p>耗时保留为最后一次观察值，不按当前时间继续增长。</p>
            </div>
          </div>

          <template v-if="statements.length > 0">
            <dl class="scope-summary" aria-label="活跃语句范围">
              <div
                v-for="scope in scopeSummary"
                :key="scope.key"
                :class="scope.className"
              >
                <dt>{{ scope.label }}</dt>
                <dd>{{ scope.count }}</dd>
              </div>
            </dl>

            <section
              v-for="group in scopeGroups"
              :key="group.key"
              class="scope-section"
              :class="group.className"
              :aria-labelledby="`active-scope-${group.key}`"
            >
              <header class="scope-heading">
                <h3 :id="`active-scope-${group.key}`">{{ group.label }}</h3>
                <span>{{ group.items.length }} 条</span>
              </header>

              <article
                v-for="statement in group.items"
                :key="statement.execution_id"
                class="active-statement"
              >
                <div class="statement-top">
                  <code class="template-id">{{ statement.template_id }}</code>
                  <span
                    class="wait-badge"
                    :class="`wait-${statement.wait_state || 'unknown'}`"
                  >
                    {{ waitLabel(statement.wait_state) }}
                  </span>
                </div>

                <div class="statement-meta">
                  <span class="elapsed-value">
                    <Timer :size="13" aria-hidden="true" />
                    {{ isStale ? "已观察（冻结）" : "已观察" }}
                    {{ formatDuration(statement.observed_elapsed_ns) }}
                  </span>
                  <span v-if="statement.lock_wait_ns !== null && statement.lock_wait_ns !== undefined">
                    锁等待 {{ formatDuration(statement.lock_wait_ns) }}
                  </span>
                  <span v-if="statement.wait_event_template">
                    等待事件 <code>{{ statement.wait_event_template }}</code>
                  </span>
                  <span
                    v-if="statement.mapping_status !== 'confirmed'"
                    class="mapping-warning"
                  >
                    {{ mappingLabel(statement.mapping_status) }}
                  </span>
                  <span class="identity-value">
                    线程 {{ statement.thread_id }} · 事件 {{ statement.event_id }}
                  </span>
                </div>

                <div
                  v-for="(source, sourceIndex) in statement.sources"
                  :key="`${statement.execution_id}-source-${sourceIndex}`"
                  class="source-sample"
                >
                  <span class="source-kind">{{ sourceKindLabel(source.kind) }}</span>
                  <template v-if="source.kind === 'http'">
                    <code v-if="source.method">{{ source.method }}</code>
                    <code v-if="source.route" class="source-route">{{ source.route }}</code>
                  </template>
                  <template v-else-if="source.kind === 'task'">
                    <code v-if="source.task">{{ source.task }}</code>
                  </template>
                  <span v-else class="source-unknown">
                    {{ sourceReasonText(source) }}
                  </span>
                  <span v-if="source.apps?.length" class="source-app">
                    {{ source.apps.join("、") }}
                  </span>
                </div>
              </article>
            </section>
          </template>

          <div v-else class="active-state">
            <Activity :size="24" aria-hidden="true" />
            <template v-if="snapshotState === 'unavailable'">
              <strong>活跃语句观察不可用</strong>
              <p>最新观察缺少完整、可用的活动快照。</p>
            </template>
            <template v-else-if="snapshotState === 'stale'">
              <strong>旧快照没有可显示的活跃语句</strong>
              <p>采集恢复后会从新的安全观察重新计算。</p>
            </template>
            <template v-else>
              <strong>当前没有活跃语句</strong>
              <p>最新采集快照未观察到正在执行的语句。</p>
            </template>
          </div>
        </template>

        <div v-else-if="!error" class="active-state">
          <Activity :size="24" aria-hidden="true" />
          <strong>尚未收到活跃语句观察</strong>
          <p>等待采集端上报活动快照。</p>
        </div>
      </div>
    </aside>
  </div>
</template>

<style scoped>
.active-backdrop {
  position: fixed;
  z-index: 50;
  inset: 0;
  display: flex;
  justify-content: flex-end;
  background: rgb(4 9 16 / 64%);
}

.active-drawer {
  width: min(620px, 100vw);
  height: 100%;
  display: grid;
  grid-template-rows: auto auto minmax(0, 1fr);
  border-left: 1px solid var(--line-strong);
  background: var(--surface);
  box-shadow: -20px 0 52px rgb(1 7 15 / 32%);
  animation: drawer-in 160ms ease-out;
}

@keyframes drawer-in {
  from {
    transform: translateX(18px);
    opacity: 0.7;
  }
  to {
    transform: translateX(0);
    opacity: 1;
  }
}

.active-header {
  min-height: 92px;
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 18px;
  padding: 20px 22px 16px;
  border-bottom: 1px solid var(--line);
}

.active-heading {
  min-width: 0;
  display: grid;
  gap: 5px;
}

.active-eyebrow {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  color: var(--muted);
  font-size: 11px;
  font-weight: 600;
}

.active-heading h2 {
  font-size: 21px;
  font-weight: 650;
  line-height: 1.25;
}

.active-instance {
  min-width: 0;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 5px 9px;
  color: var(--muted);
  font-size: 12px;
}

.active-instance strong {
  color: var(--ink);
  font-weight: 620;
  overflow-wrap: anywhere;
}

.active-instance span {
  overflow-wrap: anywhere;
}

.active-instance code {
  color: var(--ink-soft);
  font-family: var(--mono);
}

.active-header-actions {
  display: flex;
  align-items: center;
  gap: 6px;
  flex: none;
}

.icon-button {
  width: 34px;
  height: 34px;
  display: inline-grid;
  place-items: center;
  border: 1px solid var(--line-strong);
  border-radius: 6px;
  background: var(--canvas-deep);
  color: var(--ink-soft);
  cursor: pointer;
}

.icon-button:hover:not(:disabled) {
  border-color: #42628c;
  background: var(--surface-raised);
  color: var(--ink);
}

.icon-button:disabled {
  cursor: default;
  opacity: 0.55;
}

.active-status-bar {
  min-height: 48px;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px 12px;
  padding: 10px 22px;
  border-bottom: 1px solid var(--line);
  background: var(--canvas-deep);
  color: var(--muted);
  font-size: 12px;
}

.freshness-badge,
.disconnect-badge,
.wait-badge {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  padding: 2px 7px;
  border: 1px solid var(--line-strong);
  border-radius: 4px;
  font-size: 11px;
  font-weight: 600;
  white-space: nowrap;
}

.freshness-badge.is-fresh {
  border-color: rgb(70 207 179 / 40%);
  background: rgb(70 207 179 / 10%);
  color: var(--teal);
}

.freshness-badge.is-stale,
.disconnect-badge {
  border-color: rgb(227 163 93 / 42%);
  background: rgb(227 163 93 / 10%);
  color: var(--amber);
}

.snapshot-time {
  margin-left: auto;
  display: inline-flex;
  align-items: center;
  gap: 6px;
  min-width: 0;
  overflow-wrap: anywhere;
}

.snapshot-time time {
  color: var(--ink-soft);
  font-family: var(--mono);
  font-size: 11px;
}

.active-body {
  min-height: 0;
  overflow-y: auto;
  padding: 16px 22px 28px;
}

.active-error {
  display: flex;
  align-items: flex-start;
  gap: 9px;
  margin-bottom: 14px;
  padding: 10px 12px;
  border: 1px solid rgb(240 123 123 / 32%);
  border-radius: 6px;
  background: rgb(96 28 35 / 24%);
  color: #ffaaaa;
  font-size: 13px;
}

.active-error > div {
  display: grid;
  gap: 8px;
}

.secondary-action {
  width: fit-content;
  min-height: 30px;
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 0 9px;
  border: 1px solid var(--line-strong);
  border-radius: 5px;
  background: var(--surface-raised);
  color: var(--ink-soft);
  cursor: pointer;
  font-size: 12px;
}

.secondary-action:hover {
  border-color: #42628c;
  color: var(--ink);
}

.stale-notice {
  display: flex;
  align-items: flex-start;
  gap: 9px;
  margin-bottom: 14px;
  padding: 10px 12px;
  border-left: 2px solid var(--amber);
  background: rgb(227 163 93 / 8%);
  color: var(--amber);
  font-size: 12px;
}

.stale-notice > div {
  display: grid;
  gap: 2px;
}

.stale-notice p {
  color: var(--ink-soft);
  line-height: 1.45;
}

.scope-summary {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  margin: 0 0 18px;
  border-top: 1px solid var(--line);
  border-bottom: 1px solid var(--line);
}

.scope-summary > div {
  min-width: 0;
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 8px;
  padding: 10px 12px;
  border-right: 1px solid var(--line);
}

.scope-summary > div:last-child {
  border-right: 0;
}

.scope-summary dt {
  color: var(--muted);
  font-size: 11px;
}

.scope-summary dd {
  margin: 0;
  font-family: var(--mono);
  font-size: 17px;
  font-weight: 600;
}

.scope-summary .scope-target dd {
  color: var(--teal);
}

.scope-summary .scope-other dd {
  color: var(--amber);
}

.scope-summary .scope-unknown dd {
  color: var(--ink-soft);
}

.scope-section + .scope-section {
  margin-top: 20px;
}

.scope-heading {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 12px;
  padding-bottom: 7px;
  border-bottom: 1px solid var(--line-strong);
}

.scope-heading h3 {
  margin: 0;
  font-size: 13px;
  font-weight: 650;
}

.scope-heading span {
  color: var(--muted);
  font-size: 11px;
}

.scope-target .scope-heading {
  border-bottom-color: rgb(70 207 179 / 48%);
}

.scope-other .scope-heading {
  border-bottom-color: rgb(227 163 93 / 55%);
}

.active-statement {
  display: grid;
  gap: 9px;
  padding: 14px 0 15px;
  border-bottom: 1px solid var(--line);
}

.active-statement:last-child {
  border-bottom: 0;
}

.statement-top {
  min-width: 0;
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
}

.template-id {
  min-width: 0;
  color: var(--ink);
  font-family: var(--mono);
  font-size: 12px;
  line-height: 1.5;
  overflow-wrap: anywhere;
}

.wait-badge.wait-not_waiting {
  border-color: rgb(70 207 179 / 38%);
  color: var(--teal);
}

.wait-badge.wait-waiting {
  border-color: rgb(227 163 93 / 48%);
  background: rgb(227 163 93 / 9%);
  color: var(--amber);
}

.wait-badge.wait-unknown {
  color: var(--muted);
}

.statement-meta {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 5px 12px;
  color: var(--muted);
  font-size: 11px;
}

.statement-meta span {
  min-width: 0;
  overflow-wrap: anywhere;
}

.statement-meta code {
  color: var(--ink-soft);
  font-family: var(--mono);
}

.elapsed-value {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  color: var(--ink-soft);
  font-family: var(--mono);
}

.mapping-warning {
  color: var(--amber);
}

.identity-value {
  color: var(--muted);
  font-family: var(--mono);
}

.source-sample {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px 8px;
  min-width: 0;
  padding-left: 10px;
  border-left: 2px solid var(--line-strong);
  color: var(--ink-soft);
  font-size: 12px;
}

.scope-target .source-sample {
  border-left-color: rgb(70 207 179 / 45%);
}

.scope-other .source-sample {
  border-left-color: rgb(227 163 93 / 48%);
}

.source-kind {
  color: var(--muted);
  font-size: 11px;
  font-weight: 600;
}

.source-sample code {
  min-width: 0;
  color: var(--ink);
  font-family: var(--mono);
  font-size: 11px;
  overflow-wrap: anywhere;
}

.source-route {
  word-break: break-word;
}

.source-unknown,
.source-app {
  color: var(--muted);
  overflow-wrap: anywhere;
}

.active-state {
  min-height: 240px;
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  gap: 8px;
  padding: 24px;
  color: var(--muted);
  text-align: center;
}

.active-state strong {
  color: var(--ink-soft);
  font-size: 14px;
  font-weight: 620;
}

.active-state p {
  max-width: 360px;
  font-size: 12px;
  line-height: 1.5;
}

.spin {
  animation: spin 900ms linear infinite;
}

@keyframes spin {
  to {
    transform: rotate(360deg);
  }
}

@media (max-width: 640px) {
  .active-header {
    padding: 16px 15px 13px;
  }

  .active-status-bar {
    padding: 10px 15px;
  }

  .snapshot-time {
    margin-left: 0;
    width: 100%;
  }

  .active-body {
    padding: 14px 15px 24px;
  }

  .scope-summary > div {
    padding: 9px 8px;
    flex-direction: column;
    align-items: flex-start;
    gap: 1px;
  }
}

@media (prefers-reduced-motion: reduce) {
  .active-drawer,
  .spin {
    animation: none;
  }
}
</style>
