<script setup>
import { computed, ref, watch } from "vue";
import { ChevronDown, ChevronRight, Copy, Search } from "@lucide/vue";
import { matchesRecentStatement } from "../executionListModel.js";

const props = defineProps({
  mode: { type: String, required: true },
  statements: { type: Array, default: () => [] },
  snapshotAt: { type: String, default: "" },
  disconnected: { type: Boolean, default: false },
  targetDatabase: { type: String, default: "" },
  initialScopeFilter: { type: String, default: "target_database" },
  initialBusinessOnly: { type: Boolean, default: true },
  initialWindowMinutes: { type: Number, default: 5 },
  initialMinElapsedMs: { type: Number, default: 0 },
  initialQuery: { type: String, default: "" },
});
const emit = defineEmits(["filters-change"]);

const query = ref(props.initialQuery);
const sortKey = ref(props.mode === "recent" ? "captured" : "duration");
const sortDesc = ref(true);
const opened = ref(new Set());
const copiedId = ref("");
const windowMinutes = ref(props.initialWindowMinutes);
const minElapsedMs = ref(props.initialMinElapsedMs);
const scopeFilter = ref(props.initialScopeFilter);
const businessOnly = ref(props.initialBusinessOnly);
let copyTimer = null;

function currentRecentFilters() {
  return {
    scopeFilter: scopeFilter.value,
    businessOnly: businessOnly.value,
    windowMinutes: windowMinutes.value,
    minElapsedMs: minElapsedMs.value,
    query: query.value,
  };
}

watch(
  [query, scopeFilter, businessOnly, windowMinutes, minElapsedMs],
  () => emit("filters-change", currentRecentFilters()),
);

function elapsedOf(item) {
  if (item.elapsed_ns !== null && item.elapsed_ns !== undefined && Number.isFinite(Number(item.elapsed_ns))) return Number(item.elapsed_ns);
  return null;
}
function observedOf(item) {
  if (item.observed_elapsed_ns !== null && item.observed_elapsed_ns !== undefined && Number.isFinite(Number(item.observed_elapsed_ns))) return Number(item.observed_elapsed_ns);
  return null;
}
function rankOf(item) {
  const elapsed = elapsedOf(item);
  if (elapsed !== null) return { group: 0, value: elapsed };
  const observed = observedOf(item);
  if (observed !== null) return { group: 1, value: observed };
  return { group: 2, value: 0 };
}
function formatDuration(ns) {
  if (ns === null || ns === undefined || !Number.isFinite(Number(ns))) return "—";
  const ms = Number(ns) / 1_000_000;
  if (ms < 1000) return `${ms.toFixed(ms < 10 ? 2 : 0)} ms`;
  const s = ms / 1000;
  if (s < 60) return `${s.toFixed(2)} s`;
  const total = Math.floor(s);
  return `${Math.floor(total / 60)}m ${total % 60}s`;
}
function durationLabel(item) {
  const elapsed = elapsedOf(item);
  if (elapsed !== null) return formatDuration(elapsed);
  const observed = observedOf(item);
  if (observed !== null) return `已观察 ${formatDuration(observed)}`;
  return "未知";
}
function statusOf(item) {
  if (props.mode === "recent") return formatClock(item.observed_at);
  const wait = String(item.wait_state || "unknown").toLowerCase();
  const template = String(item.wait_event_template || "").toLowerCase();
  if (wait === "waiting" && template.includes("lock")) return { label: "锁等待", tone: "#c26210" };
  if (wait === "waiting" && (template.includes("io") || template.includes("file") || template.includes("table"))) return { label: "I/O 等待", tone: "#7557be" };
  if (template.includes("lock")) return { label: "锁等待", tone: "#c26210" };
  if (template.includes("io") || template.includes("file") || template.includes("table")) return { label: "I/O 等待", tone: "#7557be" };
  if (wait === "not_waiting") return { label: "执行中", tone: "#098763" };
  if (wait === "waiting") return { label: "等待中", tone: "#c26210" };
  return { label: "未知", tone: "#617186" };
}
function formatClock(value) {
  if (!value) return "—";
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return "—";
  return date.toTimeString().slice(0, 8);
}
function sqlTextOf(item) {
  return typeof item.sql_text === "string" && item.sql_text.trim() ? item.sql_text : "";
}
function sqlStatusLabel(item) {
  const text = sqlTextOf(item);
  if (text) return "";
  const status = String(item.sql_status || "missing").toLowerCase();
  if (status === "truncated") return "正文截断";
  if (status === "unsafe") return "正文不安全";
  return "正文缺失";
}
function canCopy(item) { return Boolean(sqlTextOf(item)); }
function matches(item) {
  const needle = query.value.trim().toLowerCase();
  if (!needle) return true;
  const haystack = [sqlTextOf(item), item.template_id || "", ...tableNames(item)].join(" ").toLowerCase();
  return haystack.includes(needle);
}
function tableNames(item) {
  const text = sqlTextOf(item);
  const names = [];
  const re = /\b(?:from|join|update|into)\s+([A-Za-z0-9_$]+(?:\.[A-Za-z0-9_$]+)?)/gi;
  let match;
  while ((match = re.exec(text)) !== null) names.push(match[1]);
  return names;
}
const visible = computed(() => {
  let rows = (props.statements || []).map((item, index) => ({ item, index }));
  if (props.mode === "recent") {
    const now = Date.now();
    const filters = currentRecentFilters();
    rows = rows.filter(({ item }) => matchesRecentStatement(item, filters, now));
  } else {
    rows = rows.filter(({ item }) => matches(item));
  }
  rows.sort((a, b) => {
    if (sortKey.value === "captured") {
      const at = Date.parse(a.item.first_seen_at || a.item.observed_at || "") || 0;
      const bt = Date.parse(b.item.first_seen_at || b.item.observed_at || "") || 0;
      if (at !== bt) return sortDesc.value ? bt - at : at - bt;
      return a.index - b.index;
    }
    const ar = rankOf(a.item);
    const br = rankOf(b.item);
    if (ar.group !== br.group) return ar.group - br.group;
    if (ar.value !== br.value) return sortDesc.value ? br.value - ar.value : ar.value - br.value;
    return a.index - b.index;
  });
  return rows.map(({ item }) => item);
});
function toggleSort(key) {
  if (sortKey.value === key) sortDesc.value = !sortDesc.value;
  else { sortKey.value = key; sortDesc.value = true; }
}
function toggle(item) {
  const next = new Set(opened.value);
  const id = item.execution_id;
  if (next.has(id)) next.delete(id); else next.add(id);
  opened.value = next;
}
function isOpen(item) { return opened.value.has(item.execution_id); }
async function copy(item, event) {
  event?.stopPropagation?.();
  if (!canCopy(item)) return;
  try {
    await navigator.clipboard.writeText(sqlTextOf(item));
    copiedId.value = item.execution_id;
    clearTimeout(copyTimer);
    copyTimer = setTimeout(() => { copiedId.value = ""; }, 1500);
  } catch {
    copiedId.value = "";
  }
}
function highlight(text) {
  const escaped = String(text || "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  return escaped
    .replace(/\b(SELECT|FROM|UPDATE|SET|WHERE|JOIN|ON|ORDER BY|GROUP BY|DESC|LIMIT|INSERT INTO|VALUES|DELETE|AND|IN|AS)\b/g, "<b>$1</b>")
    .replace(/\?/g, "<em>?</em>");
}
function sourceText(item) {
  const parts = [];
  for (const source of item.sources || []) {
    if (source.kind === "http") {
      const app = (source.apps || []).join("、");
      const route = [source.method, source.route].filter(Boolean).join(" ");
      parts.push([app, route].filter(Boolean).join(" "));
    } else if (source.kind === "task") {
      parts.push(source.task || "定时任务");
    } else if ((source.unknown_reasons || []).includes("source_not_observed")) {
      parts.push("无来源注释");
    } else {
      parts.push("来源未知");
    }
  }
  return parts.filter(Boolean).join(" · ") || "无来源注释";
}
function scopeText(item) {
  if (item.scope === "target_database") return "目标库";
  if (item.scope === "other_database") return "其他库";
  return "范围未知";
}
function detailText(item) {
  const parts = [sourceText(item), scopeText(item)];
  if (item.lock_wait_ns !== null && item.lock_wait_ns !== undefined) parts.push(`锁等待 ${formatDuration(item.lock_wait_ns)}`);
  if (item.wait_event_template) parts.push(`等待 ${item.wait_event_template}`);
  return parts.join("　·　");
}
</script>

<template>
  <div>
    <div class="exec-bar">
      <slot name="tabs" />
      <label class="exec-search end">
        <Search :size="16" aria-hidden="true" />
        <input v-model="query" type="search" placeholder="搜索 SQL 或表名" aria-label="搜索 SQL 或表名" />
      </label>
      <template v-if="mode === 'recent'">
        <select v-model="scopeFilter" class="exec-select" aria-label="数据库范围">
          <option value="target_database">目标库{{ targetDatabase ? " · " + targetDatabase : "" }}</option>
          <option value="all">全部范围</option>
          <option value="other_database">其他库</option>
          <option value="unknown">范围未知</option>
        </select>
        <select v-model.number="windowMinutes" class="exec-select" aria-label="时间窗口">
          <option :value="1">近 1 分钟</option>
          <option :value="5">近 5 分钟</option>
          <option :value="15">近 15 分钟</option>
        </select>
        <select v-model.number="minElapsedMs" class="exec-select" aria-label="最小耗时">
          <option :value="0">全部耗时</option>
          <option :value="100">≥ 100 ms</option>
          <option :value="1000">≥ 1 s</option>
          <option :value="5000">≥ 5 s</option>
        </select>
        <label class="exec-toggle">
          <input v-model="businessOnly" type="checkbox" />
          <span>仅业务 SQL</span>
        </label>
      </template>
      <slot name="filters" />
    </div>
    <p v-if="disconnected" class="exec-note">快照已冻结，等待采集恢复。</p>
    <div v-if="!visible.length" class="exec-panel exec-empty">没有匹配的 SQL</div>
    <div v-else class="exec-panel">
      <table class="exec-table">
        <thead>
          <tr>
            <th><button type="button" class="exec-sort" @click="toggleSort('duration')">执行时长 <span>{{ sortKey === 'duration' ? (sortDesc ? '↓' : '↑') : '' }}</span></button></th>
            <th v-if="mode === 'recent'"><button type="button" class="exec-sort" @click="toggleSort('captured')">首次捕获 <span>{{ sortKey === 'captured' ? (sortDesc ? '↓' : '↑') : '' }}</span></button></th>
            <th v-else>状态</th>
            <th>脱敏 SQL</th>
            <th>线程</th>
            <th>操作</th>
          </tr>
        </thead>
        <tbody>
          <template v-for="item in visible" :key="item.execution_id">
            <tr :class="{ selected: isOpen(item), clickable: true }" @click="toggle(item)">
              <td>
                <button type="button" class="exec-duration" :aria-expanded="isOpen(item)" @click.stop="toggle(item)">
                  <component :is="isOpen(item) ? ChevronDown : ChevronRight" :size="16" aria-hidden="true" />
                  <strong :class="{ hot: (elapsedOf(item) ?? observedOf(item) ?? 0) >= 10_000_000_000 }">{{ durationLabel(item) }}</strong>
                </button>
              </td>
              <td v-if="mode === 'recent'">{{ formatClock(item.first_seen_at || item.observed_at) }}</td>
              <td v-else><span class="exec-status" :style="{ '--tone': statusOf(item).tone }">{{ statusOf(item).label }}</span></td>
              <td>
                <code v-if="sqlTextOf(item)" class="exec-code" v-html="highlight(sqlTextOf(item))" />
                <span v-else class="muted">{{ sqlStatusLabel(item) }}<span v-if="item.template_id" class="exec-template"> · {{ item.template_id }}</span></span>
              </td>
              <td>{{ item.thread_id ?? "—" }}</td>
              <td>
                <button type="button" class="exec-copy" :disabled="!canCopy(item)" :title="canCopy(item) ? '复制脱敏 SQL' : sqlStatusLabel(item)" :aria-label="'复制脱敏 SQL'" @click="copy(item, $event)">
                  <Copy :size="15" aria-hidden="true" />复制
                </button>
                <span v-if="copiedId === item.execution_id" class="exec-copied">已复制</span>
              </td>
            </tr>
            <tr v-if="isOpen(item)" class="exec-detail">
              <td :colspan="mode === 'recent' ? 5 : 5">
                <pre v-if="sqlTextOf(item)" v-html="highlight(sqlTextOf(item))" />
                <p v-else class="muted">{{ sqlStatusLabel(item) }}</p>
                <div class="exec-meta muted">{{ detailText(item) }}</div>
              </td>
            </tr>
          </template>
        </tbody>
      </table>
    </div>
  </div>
</template>

<style scoped>
.exec-bar{display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin:24px 0 16px;min-height:42px}
.exec-search{display:flex;align-items:center;gap:10px;height:38px;background:#fff;border:1px solid #dae1eb;border-radius:8px;padding:0 11px;font-size:14px;color:#617186}
.exec-search.end{margin-left:auto}
.exec-search:focus-within{border-color:#92b6ff}
.exec-search input{outline:0;width:180px;min-width:0;border:0;background:none}
.exec-select{height:38px;background:#fff;border:1px solid #dae1eb;border-radius:8px;padding:0 11px;font-size:14px}
.exec-select:hover{border-color:#92b6ff}
.exec-toggle{display:inline-flex;align-items:center;gap:7px;height:38px;background:#fff;border:1px solid #dae1eb;border-radius:8px;padding:0 11px;font-size:14px;color:#263950;cursor:pointer}
.exec-toggle input{width:16px;height:16px;margin:0;accent-color:#205ee5}
.exec-note{margin:0 0 10px;color:#b42318;font-size:14px}
.exec-panel{background:#fff;border:1px solid #e0e6ee;border-radius:13px;box-shadow:0 2px 4px rgb(32 53 85 / 4%);overflow:auto}
.exec-table{width:100%;border-collapse:collapse;text-align:left;white-space:nowrap}
.exec-table th,.exec-table td{padding:0 18px;height:65px;border-bottom:1px solid #e5eaf1}
.exec-table th{background:#fafbfd;height:48px;color:#617186;font-weight:500;font-size:14px}
.exec-table td:first-child,.exec-table th:first-child{padding-left:25px}
.exec-table tr:last-child td{border-bottom:0}
.exec-table tr.clickable{cursor:pointer}
.exec-table tr.clickable:hover,.exec-table tr.selected{background:#f5f9ff}
.exec-sort{color:inherit;font-weight:500;background:none;border:0;padding:0;cursor:pointer}
.exec-sort:hover{color:#205ee5}
.exec-duration{display:inline-flex;align-items:center;gap:6px;background:none;border:0;padding:0;cursor:pointer;color:inherit}
.exec-duration strong.hot{color:#d46116}
.exec-status{display:inline-flex;align-items:center;gap:8px;font-size:14px;color:var(--tone)}
.exec-status:before{content:"";width:8px;height:8px;border-radius:50%;background:currentColor}
.exec-code{display:block;max-width:clamp(245px,37vw,520px);white-space:nowrap;text-overflow:ellipsis;overflow:hidden;font:14px/1.8 Consolas,monospace;color:#263950}
.exec-code :deep(b),pre :deep(b){color:#255fc9}
.exec-code :deep(em),pre :deep(em){color:#bb5314;font-style:normal}
.exec-template{font-family:Consolas,monospace;font-size:12px}
.exec-copy{display:inline-flex;align-items:center;gap:6px;color:#205ee5;background:none;border:0;padding:0;cursor:pointer}
.exec-copy:hover:not(:disabled){color:#205ee5;text-decoration:underline}
.exec-copy:disabled{color:#9aa8ba;cursor:default}
.exec-copied{margin-left:8px;color:#098763;font-size:13px}
.exec-detail td{background:#f6f9fe;padding:18px 35px 22px 52px;white-space:normal}
.exec-detail pre{margin:0;white-space:pre-wrap;overflow-wrap:anywhere;font:14px/1.8 Consolas,monospace;color:#263950}
.exec-meta{margin-top:14px;font-size:14px}
.exec-empty{padding:50px;text-align:center;color:#617186}
.muted{color:#617186}
@media(max-width:1120px){.exec-table th,.exec-table td{padding:0 10px}.exec-code{max-width:290px}}
@media(max-width:780px){.exec-search input{width:130px}.exec-code{max-width:190px}.exec-detail td{padding:15px}.exec-table th:first-child,.exec-table td:first-child{padding-left:12px}}
</style>
