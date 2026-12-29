<script setup>
import { computed } from "vue";
import { Clock3, Database } from "@lucide/vue";

const props = defineProps({
  application: {
    type: Object,
    default: null,
  },
  history: {
    type: Object,
    default: null,
  },
});

const reading = computed(() => props.application || null);
const pools = computed(() =>
  Array.isArray(reading.value?.pools) ? reading.value.pools : [],
);
const tomcat = computed(() => reading.value?.tomcat || null);
const jvm = computed(() => reading.value?.jvm || null);
const httpMetrics = computed(() => reading.value?.http || null);
const groupItems = computed(() => {
  const groups = reading.value?.groups;
  if (!groups) {
    return [];
  }
  return [
    { key: "hikaricp", label: "HikariCP", value: groups.hikaricp },
    { key: "tomcat", label: "Tomcat", value: groups.tomcat },
    { key: "jvm", label: "JVM", value: groups.jvm },
    { key: "http", label: "HTTP", value: groups.http },
  ];
});
const missingItems = computed(() => {
  const values = [
    ...(Array.isArray(reading.value?.missing) ? reading.value.missing : []),
    ...(Array.isArray(httpMetrics.value?.missing)
      ? httpMetrics.value.missing
      : []),
  ];
  return [...new Set(values)];
});

const statusLabels = {
  disabled: "已关闭",
  available: "可用",
  partial: "部分可用",
  health_only: "仅健康检查",
  permission_denied: "权限拒绝",
  timeout: "超时",
  response_too_large: "响应过大",
  redirect_blocked: "拒绝重定向",
  unavailable: "不可用",
  missing: "缺失",
};

const freshnessLabels = {
  never_available: "从未可用",
  current: "当前",
  stale: "已过期",
  interrupted: "中断",
};

const bindingLabels = {
  disabled: "已关闭",
  matched: "已绑定",
  partial: "部分绑定",
  unmatched: "未匹配",
  ambiguous: "映射不明确",
  mismatch: "目标库不一致",
  unavailable: "不可用",
};

const missingLabels = {
  application_disabled: "应用监控已关闭",
  application_timeout: "应用探测超时",
  application_permission_denied: "应用探测权限拒绝",
  application_response_too_large: "应用响应过大",
  application_redirect_blocked: "应用端点拒绝重定向",
  application_health_only: "仅开放健康检查",
  application_unavailable: "应用探测不可用",
  application_freshness_interrupted: "应用观测中断",
  application_freshness_stale: "应用观测过期",
  application_hikari_never_available: "连接池指标从未可用",
  application_hikari_missing: "连接池指标缺失",
  application_hikari_unavailable: "连接池指标不可用",
  application_hikari_freshness_never_available: "连接池从未可用",
  application_hikari_freshness_stale: "连接池指标过期",
  application_hikari_freshness_interrupted: "连接池采集中断",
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
  application_counter_regressed: "应用计数回退",
  application_sampling_gap: "应用采样中断",
  application_generation_changed: "应用进程代次变化",
  application_binding_changed: "应用绑定变化",
  application_binding_mismatch: "目标库绑定不一致",
  application_monotonic_regression: "应用单调时钟回退",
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

function formatValue(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  return new Intl.NumberFormat("zh-CN", {
    maximumFractionDigits: 3,
  }).format(Number(value));
}

function formatSeconds(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  return `${formatValue(value)} 秒`;
}

function formatMilliseconds(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  return `${formatValue(Number(value) * 1000)} ms`;
}

function formatPercent(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  return `${formatValue(Number(value) * 100)}%`;
}

function formatBytes(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  const bytes = Number(value);
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let scaled = bytes;
  let unitIndex = 0;
  while (scaled >= 1024 && unitIndex < units.length - 1) {
    scaled /= 1024;
    unitIndex += 1;
  }
  return `${formatValue(scaled)} ${units[unitIndex]}`;
}

function formatEpochSeconds(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  const date = new Date(Number(value) * 1000);
  if (Number.isNaN(date.getTime())) {
    return "未知";
  }
  return formatDateTime(date.toISOString());
}

function statusLabel(value) {
  return statusLabels[value] || value || "未知";
}

function freshnessLabel(value) {
  return freshnessLabels[value] || value || "未知";
}

function bindingLabel(value) {
  return bindingLabels[value] || value || "未知";
}

function tomcatScopeLabel(value) {
  return value === "business" ? "业务连接器" : "连接器范围未确认";
}

function httpScopeLabel(value) {
  return value === "business" ? "已排除管理流量" : "管理流量未排除";
}

function missingLabel(value) {
  return missingLabels[value] || value || "未知缺项";
}
</script>

<template>
  <div class="application-pool">
    <header class="application-heading">
      <div>
        <p class="section-label">
          <Database :size="14" aria-hidden="true" />
          APPLICATION
        </p>
        <h3>应用连接池</h3>
      </div>
      <span
        class="application-state"
        :class="`application-state-${reading?.status || 'unknown'}`"
      >
        {{ reading ? statusLabel(reading.status) : "未纳入" }}
      </span>
    </header>

    <p v-if="!reading" class="application-empty">
      未收到应用观测
    </p>

    <template v-else>
      <dl class="application-meta">
        <div>
          <dt>应用</dt>
          <dd>{{ reading.application || "—" }}</dd>
        </div>
        <div>
          <dt>绑定目标库</dt>
          <dd>{{ reading.target_database || "—" }}</dd>
        </div>
        <div>
          <dt>绑定状态</dt>
          <dd>{{ bindingLabel(reading.binding_status) }}</dd>
        </div>
        <div>
          <dt>新鲜度</dt>
          <dd>{{ freshnessLabel(reading.freshness) }}</dd>
        </div>
        <div>
          <dt>最近尝试</dt>
          <dd>{{ formatDateTime(reading.attempted_at) }}</dd>
        </div>
        <div>
          <dt>最后成功</dt>
          <dd>{{ formatDateTime(reading.last_success_at) }}</dd>
        </div>
      </dl>

      <p v-if="reading.status === 'disabled'" class="application-note">
        应用监控已关闭
      </p>

      <dl v-if="groupItems.length" class="application-groups">
        <div v-for="group in groupItems" :key="group.key">
          <dt>{{ group.label }}</dt>
          <dd>
            <strong>{{ statusLabel(group.value?.status) }}</strong>
            <span>{{ freshnessLabel(group.value?.freshness) }}</span>
            <time v-if="group.value?.last_success_at">
              <Clock3 :size="12" aria-hidden="true" />
              {{ formatDateTime(group.value.last_success_at) }}
            </time>
            <span v-else>最后成功 —</span>
          </dd>
        </div>
      </dl>

      <div v-if="reading.enabled" class="application-metric-sections">
        <section class="application-metric-section">
          <header class="application-metric-heading">
            <h4>Tomcat 请求线程</h4>
            <span
              :class="
                tomcat?.scope === 'business'
                  ? 'application-scope'
                  : 'application-scope is-warning'
              "
            >
              {{ tomcat ? tomcatScopeLabel(tomcat.scope) : "指标缺失" }}
            </span>
          </header>
          <dl class="application-metric-grid">
            <div>
              <dt>业务线程</dt>
              <dd>{{ formatValue(tomcat?.busy_threads) }}</dd>
            </div>
            <div>
              <dt>线程上限</dt>
              <dd>{{ formatValue(tomcat?.max_threads) }}</dd>
            </div>
            <div>
              <dt>占用率</dt>
              <dd>{{ formatPercent(tomcat?.utilization) }}</dd>
            </div>
          </dl>
        </section>

        <section class="application-metric-section">
          <header class="application-metric-heading">
            <h4>HTTP 结果</h4>
            <span
              :class="
                httpMetrics?.scope === 'business'
                  ? 'application-scope'
                  : 'application-scope is-warning'
              "
            >
              {{
                httpMetrics
                  ? httpScopeLabel(httpMetrics.scope)
                  : "指标缺失"
              }}
            </span>
          </header>
          <dl class="application-metric-grid">
            <div>
              <dt>窗口完成</dt>
              <dd>{{ formatValue(httpMetrics?.window_completed) }}</dd>
            </div>
            <div>
              <dt>平均耗时</dt>
              <dd>
                {{ formatMilliseconds(httpMetrics?.average_latency_seconds) }}
              </dd>
            </div>
            <div>
              <dt>5xx 比例</dt>
              <dd>{{ formatPercent(httpMetrics?.error_5xx_rate) }}</dd>
            </div>
            <div>
              <dt>窗口总耗时</dt>
              <dd>
                {{ formatSeconds(httpMetrics?.window_duration_seconds) }}
              </dd>
            </div>
            <div>
              <dt>累计完成</dt>
              <dd>{{ formatValue(httpMetrics?.completed_count) }}</dd>
            </div>
            <div>
              <dt>累计总耗时</dt>
              <dd>{{ formatSeconds(httpMetrics?.duration_seconds) }}</dd>
            </div>
            <div>
              <dt>累计 5xx</dt>
              <dd>{{ formatValue(httpMetrics?.error_5xx_count) }}</dd>
            </div>
            <div>
              <dt>健康基线</dt>
              <dd>
                {{
                  !httpMetrics
                    ? "未知"
                    : httpMetrics.baseline_ready
                      ? `${formatValue(httpMetrics.baseline_windows)} 个窗口`
                      : "基线不足"
                }}
              </dd>
            </div>
            <div>
              <dt>显著恶化</dt>
              <dd>
                {{
                  httpMetrics?.decision_ready
                    ? httpMetrics.significant
                      ? "是"
                      : "否"
                    : "未知"
                }}
              </dd>
            </div>
          </dl>
        </section>

        <section class="application-metric-section">
          <header class="application-metric-heading">
            <h4>JVM 与应用进程</h4>
            <span class="application-scope">应用级</span>
          </header>
          <dl class="application-metric-grid">
            <div>
              <dt>应用 CPU</dt>
              <dd>{{ formatPercent(jvm?.cpu_usage) }}</dd>
            </div>
            <div>
              <dt>堆使用</dt>
              <dd>{{ formatBytes(jvm?.heap_used_bytes) }}</dd>
            </div>
            <div>
              <dt>GC 暂停次数</dt>
              <dd>{{ formatValue(jvm?.gc_pause_count) }}</dd>
            </div>
            <div>
              <dt>GC 暂停耗时</dt>
              <dd>{{ formatSeconds(jvm?.gc_pause_seconds) }}</dd>
            </div>
            <div>
              <dt>启动时间</dt>
              <dd>{{ formatEpochSeconds(jvm?.start_time_seconds) }}</dd>
            </div>
          </dl>
        </section>
      </div>

      <div v-if="missingItems.length" class="application-missing">
        <strong>缺失与判断限制</strong>
        <ul>
          <li v-for="item in missingItems" :key="item">
            {{ missingLabel(item) }}
          </li>
        </ul>
      </div>

      <div v-if="pools.length" class="application-pools">
        <article
          v-for="pool in pools"
          :key="pool.alias"
          class="application-pool-item"
        >
          <header>
            <strong>{{ pool.alias }}</strong>
            <span>{{ bindingLabel(pool.binding_status) }}</span>
          </header>
          <dl class="application-pool-metrics">
            <div>
              <dt>已借</dt>
              <dd>{{ formatValue(pool.active) }}</dd>
            </div>
            <div>
              <dt>空闲</dt>
              <dd>{{ formatValue(pool.idle) }}</dd>
            </div>
            <div>
              <dt>上限</dt>
              <dd>{{ formatValue(pool.max) }}</dd>
            </div>
            <div>
              <dt>等待</dt>
              <dd>{{ formatValue(pool.pending) }}</dd>
            </div>
            <div>
              <dt>超时</dt>
              <dd>{{ formatValue(pool.timeout_total) }}</dd>
            </div>
            <div>
              <dt>获取</dt>
              <dd>{{ formatSeconds(pool.acquire_average_seconds) }}</dd>
            </div>
            <div>
              <dt>持有</dt>
              <dd>{{ formatSeconds(pool.usage_average_seconds) }}</dd>
            </div>
          </dl>
        </article>
      </div>
      <p v-else-if="reading.enabled" class="application-empty">
        当前没有可用的池数值
      </p>

      <div v-if="history?.cause === 'unknown'" class="application-cause">
        <strong>原因未知</strong>
        <span>证据不足，无法判断具体原因。</span>
      </div>
    </template>
  </div>
</template>
