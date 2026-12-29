<script setup>
import { computed } from "vue";
import {
  CheckCircle2,
  CircleAlert,
  Cpu,
  Gauge,
  HelpCircle,
  ShieldAlert,
  Timer,
  XCircle,
} from "@lucide/vue";
import {
  CPU_FOCUS_GROUP_LABELS,
  cpuFocusAvailable,
  cpuFocusCandidateBadges,
  cpuFocusConfidenceLabel,
  cpuFocusEvidenceText,
  cpuFocusEvidenceLabel,
  cpuFocusFindingText,
  cpuFocusFlagLabel,
  cpuFocusLimitLabel,
  cpuFocusMissingLabel,
  cpuFocusRoleLabel,
  cpuFocusStatusLabel,
  cpuFocusTemplateLabel,
  formatCPUCores,
  formatCPUDurationNS,
  formatCPUHours,
  formatCPUInteger,
  formatCPUPercent,
  unshownUnknownCandidates,
} from "../cpuFocus";

const props = defineProps({
  focus: {
    type: Object,
    default: null,
  },
  current: {
    type: Object,
    default: null,
  },
  history: {
    type: Object,
    default: null,
  },
  confirmedAt: {
    type: String,
    default: "",
  },
});

const currentCPU = computed(() => props.current || {});
const confirmationReading = computed(
  () =>
    props.history?.confirmation ||
    props.history?.trigger ||
    null,
);
const triggerReading = computed(() => props.history?.trigger || null);
const available = computed(() => cpuFocusAvailable(props.focus));
const frameItems = computed(() => [
  {
    key: "current",
    label: CPU_FOCUS_GROUP_LABELS.current_sustained_execution_cpu,
    frame: props.focus?.current || null,
  },
  {
    key: "event",
    label: CPU_FOCUS_GROUP_LABELS.event_sustained_execution_cpu,
    frame: props.focus?.event || null,
  },
]);
const candidateGroups = computed(() => {
  const groups = props.focus?.candidate_groups;
  return Array.isArray(groups) ? groups : [];
});
const unknownCandidates = computed(() =>
  unshownUnknownCandidates(props.focus),
);
const focusDiagnostics = computed(() => {
  const flags = Array.isArray(props.focus?.quality?.flags)
    ? props.focus.quality.flags
    : [];
  const missing = Array.isArray(props.focus?.quality?.missing)
    ? props.focus.quality.missing
    : [];
  return {
    flags: [...new Set(flags.filter(Boolean))],
    missing: [...new Set(missing.filter(Boolean))],
  };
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

function readingCapacitySummary(reading) {
  if (!reading) {
    return "未知";
  }
  const confidence = cpuFocusConfidenceLabel(
    reading.capacity_confidence || "unknown",
  );
  const trusted = reading.capacity_trusted ? "可信" : "不可信";
  return `${confidence} · ${trusted}`;
}

function frameCapacitySummary(capacity) {
  if (!capacity) {
    return "未知";
  }
  const confidence = cpuFocusConfidenceLabel(capacity.confidence || "unknown");
  const trusted = capacity.trusted ? "可信" : "不可信";
  return `${confidence} · ${trusted}`;
}

function displayCores(value, emptyText = "未知") {
  if (value === null || value === undefined) {
    return emptyText;
  }
  return formatCPUCores(value);
}

function displayTimeNS(value) {
  if (value === null || value === undefined) {
    return "未计算";
  }
  return formatCPUDurationNS(value);
}

function throttleText(throttling) {
  if (!throttling) {
    return "无记录";
  }
  const parts = [];
  if (
    throttling.throttled_periods_delta !== null &&
    throttling.throttled_periods_delta !== undefined
  ) {
    parts.push(`${formatCPUInteger(throttling.throttled_periods_delta)} 次`);
  }
  if (
    throttling.throttled_time_ns_delta !== null &&
    throttling.throttled_time_ns_delta !== undefined
  ) {
    parts.push(formatCPUDurationNS(throttling.throttled_time_ns_delta));
  }
  return parts.length ? parts.join(" · ") : "无记录";
}

function groupLabel(id) {
  return CPU_FOCUS_GROUP_LABELS[id] || id || "CPU 候选";
}

function candidateRoleText(candidate) {
  if (candidate?.role || candidate?.confidence) {
    const role = candidate.role
      ? cpuFocusRoleLabel(candidate.role)
      : "角色未判定";
    const confidence = candidate.confidence
      ? cpuFocusConfidenceLabel(candidate.confidence)
      : "未知";
    return `${role} · 置信度 ${confidence}`;
  }
  return "仅排名证据";
}

function candidateMissing(candidate) {
  const values = [
    ...(Array.isArray(candidate?.missing) ? candidate.missing : []),
    ...(Array.isArray(candidate?.evidence?.missing)
      ? candidate.evidence.missing
      : []),
  ];
  return [...new Set(values.filter(Boolean))];
}

function evidenceItems(candidate, kind) {
  const values = candidate?.evidence?.[kind];
  return Array.isArray(values) ? values : [];
}

function executionTemplateLabel(templateID) {
  const value = String(templateID || "");
  if (
    /^mysql-digest:[0-9a-f]{32}$/.test(value) ||
    /^active-event:[a-z0-9._-]{1,96}$/.test(value)
  ) {
    return value;
  }
  return "不透明执行";
}

function frameFlags(frame) {
  const values = Array.isArray(frame?.quality?.flags)
    ? frame.quality.flags
    : [];
  return [...new Set(values.filter(Boolean))];
}

function frameMissing(frame) {
  const values = Array.isArray(frame?.quality?.missing)
    ? frame.quality.missing
    : [];
  return [...new Set(values.filter(Boolean))];
}

function candidateValueText(candidate) {
  return displayCores(candidate?.current_value);
}

function assessmentValueVisible(candidate) {
  if (
    candidate?.assessment_value === null ||
    candidate?.assessment_value === undefined
  ) {
    return false;
  }
  if (
    candidate?.current_value === null ||
    candidate?.current_value === undefined
  ) {
    return true;
  }
  return (
    Math.abs(Number(candidate.assessment_value) - Number(candidate.current_value)) >
    1e-9
  );
}
</script>

<template>
  <div class="cpu-evidence">
    <header class="cpu-evidence-heading">
      <div>
        <p class="section-label">
          <Cpu :size="14" aria-hidden="true" />
          CPU EVIDENCE
        </p>
        <h2 id="cpu-evidence-title">CPU 去向与证据强度</h2>
      </div>
      <span
        class="cpu-quality-badge"
        :class="`cpu-quality-${focus?.quality?.status || 'unknown'}`"
      >
        {{ cpuFocusStatusLabel(focus) }}
      </span>
    </header>

    <div class="cpu-reading-grid">
      <article class="reading-panel">
        <header>
          <span class="reading-kicker">当前值</span>
          <strong>最新采集状态</strong>
        </header>
        <dl class="reading-metrics">
          <div>
            <dt>mysqld 实际核数</dt>
            <dd>{{ formatCPUCores(currentCPU.mysql_cores) }}</dd>
          </div>
          <div>
            <dt>可用容量</dt>
            <dd>{{ formatCPUCores(currentCPU.effective_cores) }}</dd>
          </div>
          <div>
            <dt>逻辑核数</dt>
            <dd>{{ formatCPUInteger(currentCPU.logical_cpus) }}</dd>
          </div>
          <div>
            <dt>容量使用率</dt>
            <dd>{{ formatCPUPercent(currentCPU.mysql_utilization) }}</dd>
          </div>
          <div>
            <dt>观测时间</dt>
            <dd>{{ formatDateTime(currentCPU.observed_at) }}</dd>
          </div>
          <div>
            <dt>容量可信度</dt>
            <dd>{{ readingCapacitySummary(currentCPU) }}</dd>
          </div>
        </dl>
        <div v-if="currentCPU.missing?.length" class="cpu-inline-missing">
          <span
            v-for="code in currentCPU.missing"
            :key="`current-missing-${code}`"
            class="cpu-missing-chip"
          >
            {{ cpuFocusMissingLabel(code) }}
          </span>
        </div>
      </article>

      <article class="reading-panel reading-history">
        <header>
          <span class="reading-kicker">事件历史</span>
          <strong>确认时 CPU</strong>
        </header>
        <dl class="reading-metrics">
          <div>
            <dt>确认时实际核数</dt>
            <dd>{{ formatCPUCores(confirmationReading?.mysql_cores) }}</dd>
          </div>
          <div>
            <dt>确认时可用容量</dt>
            <dd>{{ formatCPUCores(confirmationReading?.effective_cores) }}</dd>
          </div>
          <div>
            <dt>确认时逻辑核数</dt>
            <dd>{{ formatCPUInteger(confirmationReading?.logical_cpus) }}</dd>
          </div>
          <div>
            <dt>确认时使用率</dt>
            <dd>{{ formatCPUPercent(confirmationReading?.mysql_utilization) }}</dd>
          </div>
          <div>
            <dt>触发时核数</dt>
            <dd>{{ formatCPUCores(triggerReading?.mysql_cores) }}</dd>
          </div>
          <div>
            <dt>历史确认时间</dt>
            <dd>
              {{ formatDateTime(confirmationReading?.observed_at || confirmedAt) }}
            </dd>
          </div>
        </dl>
      </article>
    </div>

    <template v-if="available">
      <section class="cpu-section" aria-label="CPU 去向与对账">
        <header class="cpu-section-heading">
          <div>
            <span class="cpu-section-kicker">RESOURCE ACCOUNTING</span>
            <h3>CPU 去向与对账</h3>
          </div>
          <span class="cpu-section-note">当前与事件分列 · 不摊平差额</span>
        </header>

        <div class="cpu-frame-grid">
          <article
            v-for="item in frameItems"
            :key="item.key"
            class="cpu-frame"
            :class="`cpu-frame-${item.key}`"
          >
            <header class="cpu-frame-header">
              <div>
                <span class="cpu-frame-label">{{ item.label }}</span>
                <strong v-if="item.frame">
                  {{ formatDateTime(item.frame.start_at) }} —
                  {{ formatDateTime(item.frame.end_at) }}
                </strong>
                <strong v-else>缺少该时段证据</strong>
              </div>
              <code v-if="item.frame?.id">{{ item.frame.id }}</code>
            </header>

            <template v-if="item.frame">
              <dl class="cpu-env-grid">
                <div>
                  <dt>进程总核数</dt>
                  <dd>{{ formatCPUCores(item.frame.attribution?.process_total_cores) }}</dd>
                </div>
                <div>
                  <dt>mysqld 核数</dt>
                  <dd>{{ formatCPUCores(item.frame.cpu?.mysql?.cores) }}</dd>
                </div>
                <div>
                  <dt>可用容量</dt>
                  <dd>{{ formatCPUCores(item.frame.cpu?.capacity?.effective_cores) }}</dd>
                </div>
                <div>
                  <dt>容量可信度</dt>
                  <dd>{{ frameCapacitySummary(item.frame.cpu?.capacity) }}</dd>
                </div>
                <div>
                  <dt>逻辑核数</dt>
                  <dd>{{ formatCPUInteger(item.frame.cpu?.host?.logical_cpus) }}</dd>
                </div>
                <div>
                  <dt>容量使用率</dt>
                  <dd>{{ formatCPUPercent(item.frame.cpu?.capacity?.mysql_utilization) }}</dd>
                </div>
                <div>
                  <dt>主机其他进程</dt>
                  <dd>{{ formatCPUCores(item.frame.cpu?.host?.other_process_cores) }}</dd>
                </div>
                <div>
                  <dt>cgroup 限流</dt>
                  <dd>{{ throttleText(item.frame.cpu?.throttling) }}</dd>
                </div>
              </dl>

              <div class="cpu-breakdown" role="list" aria-label="CPU 去向分项">
                <div class="cpu-breakdown-item cpu-breakdown-total" role="listitem">
                  <span>进程总消耗</span>
                  <strong>{{ displayCores(item.frame.attribution?.process_total_cores) }}</strong>
                  <small>{{ displayTimeNS(item.frame.attribution?.process_total_cpu_time_ns) }}</small>
                </div>
                <div class="cpu-breakdown-item cpu-breakdown-sustained" role="listitem">
                  <span>持续执行</span>
                  <strong>{{ displayCores(item.frame.attribution?.sustained_cores) }}</strong>
                  <small>{{ displayTimeNS(item.frame.attribution?.sustained_cpu_time_ns) }}</small>
                </div>
                <div class="cpu-breakdown-item cpu-breakdown-background" role="listitem">
                  <span>后台</span>
                  <strong>{{ displayCores(item.frame.attribution?.background_cores) }}</strong>
                  <small>{{ displayTimeNS(item.frame.attribution?.background_cpu_time_ns) }}</small>
                </div>
                <div class="cpu-breakdown-item cpu-breakdown-collector" role="listitem">
                  <span>采集连接</span>
                  <strong>{{ displayCores(item.frame.attribution?.collector_cores) }}</strong>
                  <small>{{ displayTimeNS(item.frame.attribution?.collector_cpu_time_ns) }}</small>
                </div>
                <div class="cpu-breakdown-item cpu-breakdown-unattributed" role="listitem">
                  <span>未归因</span>
                  <strong>
                    {{ displayCores(item.frame.attribution?.unattributed_cores, "未计算") }}
                  </strong>
                  <small>{{ displayTimeNS(item.frame.attribution?.unattributed_cpu_time_ns) }}</small>
                </div>
                <div class="cpu-breakdown-item cpu-breakdown-reconciliation" role="listitem">
                  <span>对账误差</span>
                  <strong>
                    {{ displayCores(item.frame.attribution?.reconciliation_error_cores, "—") }}
                  </strong>
                  <small>{{ displayTimeNS(item.frame.attribution?.reconciliation_error_ns) }}</small>
                </div>
                <div class="cpu-breakdown-item" role="listitem">
                  <span>已解释比例</span>
                  <strong>{{ formatCPUPercent(item.frame.attribution?.explained_ratio) }}</strong>
                  <small>仅按进程总量</small>
                </div>
              </div>

              <details
                v-if="item.frame.attribution?.attributions?.length"
                class="cpu-attribution-details"
              >
                <summary>
                  执行归属明细 · {{ item.frame.attribution.attributions.length }} 项
                </summary>
                <ul>
                  <li
                    v-for="(attribution, index) in item.frame.attribution.attributions"
                    :key="`${item.key}-attr-${attribution.execution_id}-${index}`"
                  >
                    <code>{{ executionTemplateLabel(attribution.template_id) }}</code>
                    <span>{{ formatCPUCores(attribution.cores) }}</span>
                    <span>{{ formatCPUDurationNS(attribution.cpu_time_ns) }}</span>
                    <small>
                      线程 {{ attribution.thread_id }} · 事件 {{ attribution.event_id }}
                    </small>
                  </li>
                </ul>
              </details>

              <div class="cpu-frame-findings">
                <div v-if="item.frame.findings?.facts?.length" class="cpu-finding-group">
                  <h4>
                    <CheckCircle2 :size="14" aria-hidden="true" />
                    事实
                  </h4>
                  <ul>
                    <li
                      v-for="(finding, index) in item.frame.findings.facts"
                      :key="`${item.key}-fact-${finding.code}-${index}`"
                    >
                      {{ cpuFocusFindingText(finding) }}
                    </li>
                  </ul>
                </div>
                <div v-if="item.frame.findings?.inferences?.length" class="cpu-finding-group">
                  <h4>
                    <Gauge :size="14" aria-hidden="true" />
                    推断
                  </h4>
                  <ul>
                    <li
                      v-for="(finding, index) in item.frame.findings.inferences"
                      :key="`${item.key}-inference-${finding.code}-${index}`"
                    >
                      {{ cpuFocusFindingText(finding) }}
                    </li>
                  </ul>
                </div>
                <div v-if="item.frame.findings?.counterevidence?.length" class="cpu-finding-group">
                  <h4>
                    <XCircle :size="14" aria-hidden="true" />
                    反证
                  </h4>
                  <ul>
                    <li
                      v-for="(finding, index) in item.frame.findings.counterevidence"
                      :key="`${item.key}-counter-${finding.code}-${index}`"
                    >
                      {{ cpuFocusFindingText(finding) }}
                    </li>
                  </ul>
                </div>
                <div v-if="item.frame.findings?.limitations?.length" class="cpu-finding-group">
                  <h4>
                    <ShieldAlert :size="14" aria-hidden="true" />
                    限制
                  </h4>
                  <ul>
                    <li
                      v-for="code in item.frame.findings.limitations"
                      :key="`${item.key}-limit-${code}`"
                    >
                      {{ cpuFocusLimitLabel(code) }}
                    </li>
                  </ul>
                </div>
              </div>

              <div
                v-if="frameFlags(item.frame).length || frameMissing(item.frame).length"
                class="cpu-frame-diagnostics"
              >
                <span
                  v-for="flag in frameFlags(item.frame)"
                  :key="`${item.key}-flag-${flag}`"
                  class="cpu-flag-chip"
                >
                  {{ cpuFocusFlagLabel(flag) }}
                </span>
                <span
                  v-for="code in frameMissing(item.frame)"
                  :key="`${item.key}-missing-${code}`"
                  class="cpu-missing-chip"
                >
                  {{ cpuFocusMissingLabel(code) }}
                </span>
              </div>
            </template>

            <div v-else class="cpu-frame-empty">
              <CircleAlert :size="18" aria-hidden="true" />
              <span>该时段缺少可用的 CPU 观测。</span>
            </div>
          </article>
        </div>
      </section>

      <section class="cpu-section cpu-candidates-section" aria-label="CPU 候选">
        <header class="cpu-section-heading">
          <div>
            <span class="cpu-section-kicker">CANDIDATES</span>
            <h3>CPU 资源分支候选</h3>
          </div>
          <span class="cpu-section-note">最多 3 项 · 保留跨界并列与未知</span>
        </header>

        <div v-if="candidateGroups.length" class="cpu-candidate-groups">
          <section
            v-for="group in candidateGroups"
            :key="group.id"
            class="cpu-candidate-group"
          >
            <header class="cpu-candidate-group-header">
              <div>
                <h4>{{ groupLabel(group.id) }}</h4>
                <span>
                  {{ group.candidates?.length || 0 }} 项
                  <template v-if="group.omitted_candidates > 0">
                    · 省略 {{ group.omitted_candidates }}
                  </template>
                </span>
              </div>
              <span v-if="group.missing?.length" class="cpu-candidate-group-missing">
                {{ group.missing.map(cpuFocusMissingLabel).join(" · ") }}
              </span>
            </header>

            <div v-if="group.candidates?.length" class="cpu-candidate-list">
              <article
                v-for="(candidate, index) in group.candidates"
                :key="`${group.id}-${candidate.template?.digest || candidate.template?.attribution_template_id || index}-${candidate.rank}`"
                class="cpu-candidate"
              >
                <header class="cpu-candidate-top">
                  <code>{{ cpuFocusTemplateLabel(candidate.template) }}</code>
                  <div class="cpu-candidate-badges">
                    <span
                      v-for="badge in cpuFocusCandidateBadges(candidate)"
                      :key="`${group.id}-${index}-${badge}`"
                      class="cpu-candidate-badge"
                      :class="[
                        `is-${candidate.evidence_level || 'unknown'}`,
                        {
                        'is-tie': badge.startsWith('并列'),
                        'is-boundary': badge === '跨前三边界',
                        },
                      ]"
                    >
                      {{ badge }}
                    </span>
                  </div>
                </header>

                <div class="cpu-candidate-meta">
                  <span
                    class="cpu-role-badge"
                    :class="`confidence-${candidate.confidence || 'unknown'}`"
                  >
                    {{ candidateRoleText(candidate) }}
                  </span>
                  <span class="cpu-candidate-value">
                    排名值 {{ candidateValueText(candidate) }}
                  </span>
                  <span
                    v-if="assessmentValueVisible(candidate)"
                    class="cpu-candidate-value"
                  >
                    诊断值 {{ formatCPUCores(candidate.assessment_value) }}
                  </span>
                  <span
                    v-if="candidate.tied"
                    class="cpu-candidate-tie-note"
                  >
                    并列组 {{ candidate.tie_group || "—" }} ·
                    {{ candidate.tie_size || 1 }} 项
                  </span>
                </div>

                <div
                  v-if="candidate.reason_codes?.length"
                  class="cpu-candidate-reasons"
                >
                  {{ candidate.reason_codes.map(cpuFocusEvidenceLabel).join(" · ") }}
                </div>

                <details class="cpu-candidate-evidence">
                  <summary>
                    事实 {{ evidenceItems(candidate, "facts").length }} · 推断
                    {{ evidenceItems(candidate, "inferences").length }} · 反证
                    {{ evidenceItems(candidate, "counterevidence").length }} · 缺失
                    {{ candidateMissing(candidate).length }}
                  </summary>
                  <div class="cpu-candidate-evidence-grid">
                    <div>
                      <h5>事实</h5>
                      <ul v-if="evidenceItems(candidate, 'facts').length">
                        <li
                          v-for="(item, itemIndex) in evidenceItems(candidate, 'facts')"
                          :key="`fact-${index}-${itemIndex}`"
                        >
                          {{ cpuFocusEvidenceText(item) }}
                          <code v-if="item.execution_id">{{ item.execution_id }}</code>
                        </li>
                      </ul>
                      <p v-else>无记录</p>
                    </div>
                    <div>
                      <h5>推断</h5>
                      <ul v-if="evidenceItems(candidate, 'inferences').length">
                        <li
                          v-for="(item, itemIndex) in evidenceItems(candidate, 'inferences')"
                          :key="`inference-${index}-${itemIndex}`"
                        >
                          {{ cpuFocusEvidenceText(item) }}
                        </li>
                      </ul>
                      <p v-else>无记录</p>
                    </div>
                    <div>
                      <h5>反证</h5>
                      <ul v-if="evidenceItems(candidate, 'counterevidence').length">
                        <li
                          v-for="(item, itemIndex) in evidenceItems(candidate, 'counterevidence')"
                          :key="`counter-${index}-${itemIndex}`"
                        >
                          {{ cpuFocusEvidenceText(item) }}
                        </li>
                      </ul>
                      <p v-else>无记录</p>
                    </div>
                    <div>
                      <h5>缺失</h5>
                      <ul v-if="candidateMissing(candidate).length">
                        <li
                          v-for="code in candidateMissing(candidate)"
                          :key="`missing-${index}-${code}`"
                        >
                          {{ cpuFocusMissingLabel(code) }}
                        </li>
                      </ul>
                      <p v-else>无记录</p>
                    </div>
                  </div>
                </details>
              </article>
            </div>

            <div v-else class="cpu-candidate-empty">
              <HelpCircle :size="18" aria-hidden="true" />
              <span>该时段没有已确认的持续执行 CPU 归属。</span>
            </div>
          </section>
        </div>

        <div v-else class="cpu-candidate-empty cpu-candidate-empty-global">
          <HelpCircle :size="20" aria-hidden="true" />
          <div>
            <strong>CPU 候选未知</strong>
            <p>Server 未返回可展示的持续执行 CPU 资源分支候选。</p>
          </div>
        </div>

        <section v-if="unknownCandidates.length" class="cpu-unknown-candidates">
          <header>
            <h4>其他未知候选</h4>
            <span>{{ unknownCandidates.length }} 项</span>
          </header>
          <ul>
            <li
              v-for="(item, index) in unknownCandidates"
              :key="`${item.group}-${index}`"
            >
              <div>
                <code>{{ cpuFocusTemplateLabel(item.candidate.template) }}</code>
                <span>{{ groupLabel(item.group) }}</span>
              </div>
              <div>
                <span>证据 未知</span>
                <span v-if="item.candidate.rank">排名 {{ item.candidate.rank }}</span>
                <span v-if="item.candidate.missing?.length">
                  {{ item.candidate.missing.map(cpuFocusMissingLabel).join(" · ") }}
                </span>
              </div>
            </li>
          </ul>
        </section>
      </section>

      <div
        v-if="focusDiagnostics.flags.length || focusDiagnostics.missing.length"
        class="cpu-focus-diagnostics"
      >
        <header>
          <Timer :size="14" aria-hidden="true" />
          <strong>投影质量与缺失</strong>
        </header>
        <div>
          <span
            v-for="flag in focusDiagnostics.flags"
            :key="`focus-flag-${flag}`"
            class="cpu-flag-chip"
          >
            {{ cpuFocusFlagLabel(flag) }}
          </span>
          <span
            v-for="code in focusDiagnostics.missing"
            :key="`focus-missing-${code}`"
            class="cpu-missing-chip"
          >
            {{ cpuFocusMissingLabel(code) }}
          </span>
        </div>
      </div>
    </template>

    <div v-else class="cpu-focus-unavailable">
      <CircleAlert :size="20" aria-hidden="true" />
      <div>
        <strong>冻结 CPU 证据不可用</strong>
        <p>该事件没有可用的 CPU 去向投影，已保留缺失标记。</p>
      </div>
    </div>
  </div>
</template>

<style scoped>
.cpu-evidence {
  display: grid;
  gap: 18px;
  min-width: 0;
}

.cpu-evidence-heading {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 14px;
}

.cpu-evidence-heading h2 {
  margin-top: 4px;
  color: var(--ink);
  font-size: 18px;
  font-weight: 630;
}

.cpu-quality-badge,
.cpu-flag-chip,
.cpu-missing-chip,
.cpu-candidate-badge,
.cpu-role-badge {
  display: inline-flex;
  align-items: center;
  width: fit-content;
  max-width: 100%;
  min-height: 22px;
  padding: 2px 7px;
  border: 1px solid var(--line-strong);
  border-radius: 4px;
  color: var(--ink-soft);
  font-size: 11px;
  overflow-wrap: anywhere;
}

.cpu-quality-ok {
  border-color: rgb(70 207 179 / 42%);
  color: var(--teal);
}

.cpu-quality-partial {
  border-color: rgb(227 163 93 / 42%);
  color: var(--amber);
}

.cpu-quality-unavailable,
.cpu-quality-invalid {
  border-color: rgb(240 123 123 / 42%);
  color: #ffaaaa;
}

.cpu-reading-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 16px;
}

.cpu-inline-missing {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  margin-top: 12px;
  padding-top: 10px;
  border-top: 1px solid var(--line);
}

.cpu-section {
  display: grid;
  gap: 12px;
  min-width: 0;
  padding-top: 15px;
  border-top: 1px solid var(--line);
}

.cpu-section-heading {
  display: flex;
  align-items: flex-end;
  justify-content: space-between;
  gap: 14px;
}

.cpu-section-kicker {
  color: var(--blue);
  font-size: 10px;
  font-weight: 650;
}

.cpu-section-heading h3 {
  margin-top: 2px;
  color: var(--ink);
  font-size: 15px;
  font-weight: 630;
}

.cpu-section-note {
  color: var(--muted);
  font-size: 11px;
  text-align: right;
}

.cpu-frame-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 14px;
}

.cpu-frame {
  min-width: 0;
  display: grid;
  gap: 12px;
  padding: 14px;
  border: 1px solid var(--line);
  border-top: 2px solid var(--blue);
  border-radius: 6px;
  background: var(--surface);
}

.cpu-frame-event {
  border-top-color: var(--amber);
}

.cpu-frame-header {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 10px;
  padding-bottom: 9px;
  border-bottom: 1px solid var(--line);
}

.cpu-frame-header > div {
  min-width: 0;
  display: grid;
  gap: 3px;
}

.cpu-frame-label {
  color: var(--blue);
  font-size: 11px;
  font-weight: 650;
}

.cpu-frame-event .cpu-frame-label {
  color: var(--amber);
}

.cpu-frame-header strong {
  color: var(--ink-soft);
  font-family: var(--mono);
  font-size: 10px;
  font-weight: 500;
  overflow-wrap: anywhere;
}

.cpu-frame-header code {
  flex: none;
  color: var(--muted);
  font-family: var(--mono);
  font-size: 10px;
}

.cpu-env-grid {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 10px 12px;
  margin: 0;
}

.cpu-env-grid > div {
  min-width: 0;
}

.cpu-env-grid dt {
  color: var(--muted);
  font-size: 10px;
}

.cpu-env-grid dd {
  margin-top: 3px;
  color: var(--ink-soft);
  font-family: var(--mono);
  font-size: 11px;
  overflow-wrap: anywhere;
}

.cpu-breakdown {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 1px;
  border: 1px solid var(--line);
  border-radius: 5px;
  background: var(--line);
  overflow: hidden;
}

.cpu-breakdown-item {
  min-width: 0;
  display: grid;
  gap: 2px;
  padding: 8px 9px;
  background: var(--canvas-deep);
}

.cpu-breakdown-item span {
  color: var(--muted);
  font-size: 10px;
}

.cpu-breakdown-item strong {
  color: var(--ink);
  font-family: var(--mono);
  font-size: 12px;
  font-weight: 600;
  overflow-wrap: anywhere;
}

.cpu-breakdown-item small {
  color: var(--muted);
  font-family: var(--mono);
  font-size: 10px;
}

.cpu-breakdown-sustained strong {
  color: var(--teal);
}

.cpu-breakdown-unattributed strong,
.cpu-breakdown-reconciliation strong {
  color: var(--amber);
}

.cpu-attribution-details {
  padding-top: 8px;
  border-top: 1px solid var(--line);
}

.cpu-attribution-details summary,
.cpu-candidate-evidence summary {
  color: var(--ink-soft);
  cursor: pointer;
  font-size: 11px;
}

.cpu-attribution-details ul,
.cpu-finding-group ul,
.cpu-unknown-candidates ul,
.cpu-candidate-evidence ul {
  margin: 8px 0 0;
  padding: 0;
  list-style: none;
}

.cpu-attribution-details li {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 6px 10px;
  padding: 6px 0;
  border-top: 1px solid var(--line);
  color: var(--muted);
  font-size: 10px;
}

.cpu-attribution-details code,
.cpu-candidate code {
  overflow-wrap: anywhere;
  color: var(--ink-soft);
  font-family: var(--mono);
  font-size: 11px;
}

.cpu-frame-findings {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 10px 14px;
  padding-top: 9px;
  border-top: 1px solid var(--line);
}

.cpu-finding-group h4,
.cpu-finding-group + .cpu-finding-group h4 {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  color: var(--ink-soft);
  font-size: 11px;
  font-weight: 650;
}

.cpu-finding-group li {
  padding: 4px 0;
  border-top: 1px solid var(--line);
  color: var(--muted);
  font-size: 11px;
  overflow-wrap: anywhere;
}

.cpu-finding-group li:first-child {
  border-top: 0;
}

.cpu-frame-diagnostics,
.cpu-focus-diagnostics > div {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

.cpu-frame-diagnostics {
  padding-top: 9px;
  border-top: 1px solid var(--line);
}

.cpu-flag-chip {
  border-color: rgb(227 163 93 / 34%);
  color: #f0bd80;
}

.cpu-missing-chip {
  border-color: rgb(240 123 123 / 30%);
  color: #f0a5a5;
}

.cpu-frame-empty,
.cpu-focus-unavailable {
  display: flex;
  align-items: flex-start;
  gap: 9px;
  padding: 12px;
  border-left: 2px solid var(--amber);
  background: rgb(227 163 93 / 8%);
  color: var(--amber);
  font-size: 12px;
}

.cpu-focus-unavailable strong {
  display: block;
  color: var(--ink-soft);
  font-size: 13px;
  font-weight: 620;
}

.cpu-focus-unavailable p {
  margin-top: 3px;
  color: var(--muted);
}

.cpu-candidate-groups {
  display: grid;
  gap: 16px;
}

.cpu-candidate-group {
  display: grid;
  gap: 8px;
  min-width: 0;
}

.cpu-candidate-group-header {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
  padding-bottom: 7px;
  border-bottom: 1px solid var(--line);
}

.cpu-candidate-group-header > div {
  display: flex;
  align-items: baseline;
  flex-wrap: wrap;
  gap: 5px 10px;
}

.cpu-candidate-group-header h4 {
  color: var(--ink-soft);
  font-size: 13px;
  font-weight: 650;
}

.cpu-candidate-group-header span {
  color: var(--muted);
  font-size: 11px;
}

.cpu-candidate-group-missing {
  max-width: 48%;
  text-align: right;
  overflow-wrap: anywhere;
}

.cpu-candidate-list {
  display: grid;
  gap: 8px;
}

.cpu-candidate {
  display: grid;
  gap: 8px;
  padding: 11px 12px;
  border: 1px solid var(--line);
  border-radius: 5px;
  background: var(--surface);
}

.cpu-candidate-top {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
}

.cpu-candidate-top code {
  color: var(--ink);
  font-size: 12px;
  line-height: 1.45;
}

.cpu-candidate-badges {
  display: flex;
  flex-wrap: wrap;
  justify-content: flex-end;
  gap: 5px;
}

.cpu-candidate-badge.is-tie,
.cpu-candidate-badge.is-boundary {
  border-color: rgb(227 163 93 / 45%);
  color: var(--amber);
}

.cpu-candidate-badge.is-high {
  border-color: rgb(70 207 179 / 45%);
  color: var(--teal);
}

.cpu-candidate-badge.is-unknown,
.cpu-candidate-badge.is-low {
  color: var(--muted);
}

.cpu-candidate-meta {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px 12px;
  color: var(--ink-soft);
  font-size: 11px;
}

.cpu-role-badge.confidence-high {
  border-color: rgb(70 207 179 / 45%);
  color: var(--teal);
}

.cpu-role-badge.confidence-medium {
  border-color: rgb(227 163 93 / 45%);
  color: #f0bd80;
}

.cpu-role-badge.confidence-low,
.cpu-role-badge.confidence-unknown {
  color: var(--muted);
}

.cpu-candidate-value {
  font-family: var(--mono);
}

.cpu-candidate-tie-note {
  color: var(--amber);
}

.cpu-candidate-reasons {
  color: var(--muted);
  font-family: var(--mono);
  font-size: 10px;
  overflow-wrap: anywhere;
}

.cpu-candidate-evidence {
  padding-top: 7px;
  border-top: 1px solid var(--line);
}

.cpu-candidate-evidence-grid {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 10px;
  margin-top: 8px;
}

.cpu-candidate-evidence-grid h5 {
  color: var(--ink-soft);
  font-size: 11px;
  font-weight: 650;
}

.cpu-candidate-evidence-grid li,
.cpu-candidate-evidence-grid p {
  margin-top: 4px;
  color: var(--muted);
  font-size: 10px;
  overflow-wrap: anywhere;
}

.cpu-candidate-evidence-grid li code {
  display: block;
  margin-top: 2px;
  color: var(--muted);
  font-size: 10px;
}

.cpu-candidate-empty {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 10px 0;
  color: var(--muted);
  font-size: 12px;
}

.cpu-candidate-empty-global {
  padding: 14px 0 2px;
}

.cpu-candidate-empty-global strong {
  display: block;
  color: var(--ink-soft);
  font-size: 13px;
}

.cpu-candidate-empty-global p {
  margin-top: 3px;
}

.cpu-unknown-candidates {
  display: grid;
  gap: 7px;
  padding-top: 11px;
  border-top: 1px solid var(--line);
}

.cpu-unknown-candidates header {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 12px;
}

.cpu-unknown-candidates h4 {
  color: var(--ink-soft);
  font-size: 12px;
  font-weight: 650;
}

.cpu-unknown-candidates header span {
  color: var(--muted);
  font-size: 11px;
}

.cpu-unknown-candidates li {
  display: grid;
  gap: 4px;
  padding: 7px 0;
  border-top: 1px solid var(--line);
  color: var(--muted);
  font-size: 11px;
}

.cpu-unknown-candidates li:first-child {
  border-top: 0;
}

.cpu-unknown-candidates li > div {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 5px 10px;
}

.cpu-focus-diagnostics {
  display: grid;
  gap: 7px;
  padding-top: 12px;
  border-top: 1px solid var(--line);
}

.cpu-focus-diagnostics header {
  display: flex;
  align-items: center;
  gap: 6px;
  color: var(--muted);
  font-size: 11px;
}

@media (max-width: 1040px) {
  .cpu-frame-grid,
  .cpu-reading-grid {
    grid-template-columns: minmax(0, 1fr);
  }

  .cpu-candidate-evidence-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

@media (max-width: 800px) {
  .cpu-env-grid,
  .cpu-breakdown {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

@media (max-width: 640px) {
  .cpu-evidence-heading,
  .cpu-section-heading,
  .cpu-candidate-group-header,
  .cpu-candidate-top {
    align-items: flex-start;
    flex-direction: column;
  }

  .cpu-section-note,
  .cpu-candidate-group-missing {
    max-width: none;
    text-align: left;
  }

  .cpu-candidate-badges {
    justify-content: flex-start;
  }

  .cpu-frame-findings,
  .cpu-candidate-evidence-grid {
    grid-template-columns: minmax(0, 1fr);
  }
}
</style>
