<script setup>
import { computed } from "vue";
import { CircleAlert, Clock3, Database, Gauge } from "@lucide/vue";

const props = defineProps({
  connectionSnapshot: {
    type: Object,
    default: null,
  },
  ioSnapshot: {
    type: Object,
    default: null,
  },
  connectionHistory: {
    type: Object,
    default: null,
  },
  ioHistory: {
    type: Object,
    default: null,
  },
  connectionBranch: {
    type: Object,
    default: null,
  },
  ioBranch: {
    type: Object,
    default: null,
  },
});

const connection = computed(
  () =>
    props.connectionSnapshot ||
    props.connectionHistory?.selected ||
    props.connectionHistory?.latest ||
    null,
);
const io = computed(
  () =>
    props.ioSnapshot ||
    props.ioHistory?.selected ||
    props.ioHistory?.latest ||
    null,
);
const connectionReport = computed(() => connection.value?.connection || null);
const ioReport = computed(() => io.value?.io || null);

const stateLabels = {
  baseline: "基线",
  normal: "未见压力",
  elevated: "同步压力异常",
  restricted: "证据受限",
  server_restarted: "重启 / 新代次",
  counter_regression: "计数回退",
  sampling_gap: "采样空洞",
  unavailable: "不可用",
};
const refusalStateLabels = {
  baseline: "基线",
  none: "无新增",
  increased: "新增拒绝",
  server_restarted: "重启 / 新代次",
  counter_regression: "计数回退",
  sampling_gap: "采样空洞",
  unavailable: "不可用",
};
const branchStatusLabels = {
  pending: "观察中",
  confirmed: "已确认",
  recovered: "已恢复",
  short_peak: "短峰未确认",
};
const qualityLabels = {
  ok: "完整",
  partial: "部分可用",
  unavailable: "不可用",
  invalid: "无效",
};
const sourceLabels = {
  available: "可用",
  partial: "部分可用",
  disabled: "已关闭",
  permission_denied: "权限拒绝",
  timeout: "超时",
  unavailable: "不可用",
};
const evidenceLabels = {
  global_status_observed: "已读取全局状态",
  threads_connected_observed: "已读取已连接数",
  threads_running_observed: "已读取运行线程数",
  max_connections_observed: "已读取连接上限",
  connection_refusal_counter_observed: "已读取拒绝连接计数",
  connection_refusal_increased: "新增拒绝连接",
  connection_refusal_not_increased: "未见新增拒绝",
  connection_pressure_observed: "连接利用率达到压力阈值",
  innodb_data_activity_observed: "观察到 InnoDB 数据读写活动",
  innodb_wait_pressure_observed: "观察到 InnoDB 等待压力",
  innodb_pending_io_observed: "观察到待完成 I/O",
  innodb_io_pressure_observed: "数据活动与等待同步异常",
  innodb_io_pressure_not_observed: "未见同步 I/O 压力",
  sustained_valid_health_60s: "连续 60 秒有效健康",
  row_lock_current_waits_observed: "已读取当前行锁等待数",
  metadata_locks_observed: "已读取元数据锁",
  transactions_observed: "已读取事务快照",
  no_row_lock_wait_observed: "未见行锁等待",
  no_metadata_lock_pending_observed: "未见待处理元数据锁",
  connection_event_independent_of_cpu: "连接事件独立于 CPU",
  row_lock_edges_observed: "观察到事务锁等待边",
  row_lock_blockers_ranked: "沿锁等待链还原阻塞事务",
  row_lock_wait_unresolved: "部分锁等待关系未解析",
  lock_wait_observed: "观察到行锁等待",
};
const missingLabels = {
  global_status_unavailable: "全局状态不可用",
  global_status_permission_denied: "全局状态权限拒绝",
  global_status_timeout: "全局状态超时",
  max_connections_unavailable: "缺少连接上限",
  threads_connected_unavailable: "缺少已连接数",
  threads_running_unavailable: "缺少运行线程数",
  connection_refusal_counter_unavailable: "缺少拒绝连接计数",
  connection_refusal_counter_regression: "拒绝连接计数回退",
  innodb_io_unavailable: "I/O 指标不可用",
  innodb_io_permission_denied: "I/O 指标权限拒绝",
  innodb_io_timeout: "I/O 指标读取超时",
  innodb_io_comparison_unavailable: "缺少相邻有效基线，无法差分",
  innodb_io_evidence_incomplete: "I/O 证据不完整，不能确认或恢复",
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
  sampling_gap: "采样存在空洞",
  monotonic_regression: "单调时钟回退",
  server_generation_changed: "数据库代次变化",
  innodb_io_counter_regression: "I/O 计数回退",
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
  connection_mapping_incomplete: "连接映射不完整",
  server_generation_unavailable: "数据库代次不可用",
};

function formatInteger(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  return new Intl.NumberFormat("zh-CN", {
    maximumFractionDigits: 0,
  }).format(Number(value));
}

function formatSignedInteger(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  const number = Number(value);
  const formatted = formatInteger(Math.abs(number));
  if (number > 0) {
    return `+${formatted}`;
  }
  if (number < 0) {
    return `-${formatted}`;
  }
  return "0";
}

function formatPercent(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  return `${new Intl.NumberFormat("zh-CN", {
    maximumFractionDigits: 1,
  }).format(Number(value) * 100)}%`;
}

function formatBytes(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  const bytes = Number(value);
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let scaled = bytes;
  let index = 0;
  while (scaled >= 1024 && index < units.length - 1) {
    scaled /= 1024;
    index += 1;
  }
  return `${new Intl.NumberFormat("zh-CN", {
    maximumFractionDigits: 2,
  }).format(scaled)} ${units[index]}`;
}

function formatSignedBytes(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "未知";
  }
  const number = Number(value);
  const formatted = formatBytes(Math.abs(number));
  if (number > 0) {
    return `+${formatted}`;
  }
  if (number < 0) {
    return `-${formatted}`;
  }
  return "0 B";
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

function stateLabel(value) {
  return stateLabels[value] || value || "未知";
}

function refusalStateLabel(value) {
  return refusalStateLabels[value] || value || "未知";
}

function branchStatusLabel(value) {
  return branchStatusLabels[value] || value || "未分列";
}

function qualityLabel(value) {
  return qualityLabels[value] || value || "未知";
}

function sourceLabel(value) {
  return sourceLabels[value] || value || "未知";
}

function evidenceLabel(code) {
  return evidenceLabels[code] || code || "证据";
}

function missingLabel(code) {
  return missingLabels[code] || code || "未知缺项";
}

function pairText(raw, delta, formatter, signedFormatter) {
  if (raw === null || raw === undefined) {
    return "未知";
  }
  const rawText = formatter(raw);
  if (delta === null || delta === undefined) {
    return `${rawText} · Δ 未知`;
  }
  return `${rawText} · Δ ${signedFormatter(delta)}`;
}

const connectionMetrics = computed(() => {
  const value = connectionReport.value || {};
  return [
    { label: "已连接", value: formatInteger(value.threads_connected) },
    { label: "运行中", value: formatInteger(value.threads_running) },
    { label: "连接上限", value: formatInteger(value.max_connections) },
    { label: "利用率", value: formatPercent(value.connection_utilization) },
    { label: "拒绝总数", value: formatInteger(value.connection_refusal_total) },
    { label: "新增拒绝", value: formatSignedInteger(value.connection_refusal_delta) },
    {
      label: "拒绝状态",
      value: refusalStateLabel(value.connection_refusal_state),
    },
    {
      label: "分支状态",
      value: branchStatusLabel(props.connectionBranch?.status),
    },
  ];
});

const ioMetrics = computed(() => {
  const value = ioReport.value || {};
  const pendingData = `${formatInteger(value.innodb_data_pending_reads)} / ${formatInteger(value.innodb_data_pending_writes)}`;
  const pendingLog = `${formatInteger(value.innodb_os_log_pending_fsyncs)} / ${formatInteger(value.innodb_os_log_pending_writes)}`;
  return [
    {
      label: "数据读取",
      value: pairText(
        value.innodb_data_read,
        value.innodb_data_read_delta,
        formatBytes,
        formatSignedBytes,
      ),
    },
    {
      label: "数据写入",
      value: pairText(
        value.innodb_data_written,
        value.innodb_data_written_delta,
        formatBytes,
        formatSignedBytes,
      ),
    },
    {
      label: "读取操作",
      value: pairText(
        value.innodb_data_reads,
        value.innodb_data_reads_delta,
        formatInteger,
        formatSignedInteger,
      ),
    },
    {
      label: "写入操作",
      value: pairText(
        value.innodb_data_writes,
        value.innodb_data_writes_delta,
        formatInteger,
        formatSignedInteger,
      ),
    },
    {
      label: "物理读",
      value: pairText(
        value.innodb_buffer_pool_reads,
        value.innodb_buffer_pool_reads_delta,
        formatInteger,
        formatSignedInteger,
      ),
    },
    {
      label: "缓冲池读请求",
      value: pairText(
        value.innodb_buffer_pool_read_requests,
        value.innodb_buffer_pool_read_requests_delta,
        formatInteger,
        formatSignedInteger,
      ),
    },
    {
      label: "日志等待",
      value: pairText(
        value.innodb_log_waits,
        value.innodb_log_waits_delta,
        formatInteger,
        formatSignedInteger,
      ),
    },
    {
      label: "缓冲池等待空闲页",
      value: pairText(
        value.innodb_buffer_pool_wait_free,
        value.innodb_buffer_pool_wait_free_delta,
        formatInteger,
        formatSignedInteger,
      ),
    },
    { label: "待完成数据 读/写", value: pendingData },
    { label: "待完成日志 sync/写", value: pendingLog },
  ];
});

const missingItems = computed(() => {
  const values = [
    ...(Array.isArray(props.connectionHistory?.missing)
      ? props.connectionHistory.missing
      : []),
    ...(Array.isArray(connection.value?.quality?.missing)
      ? connection.value.quality.missing
      : []),
    ...(Array.isArray(connection.value?.evidence?.missing)
      ? connection.value.evidence.missing
      : []),
    ...(Array.isArray(props.ioHistory?.missing) ? props.ioHistory.missing : []),
    ...(Array.isArray(io.value?.quality?.missing) ? io.value.quality.missing : []),
    ...(Array.isArray(ioReport.value?.quality?.missing)
      ? ioReport.value.quality.missing
      : []),
    ...(Array.isArray(io.value?.evidence?.missing) ? io.value.evidence.missing : []),
    ...(Array.isArray(props.ioBranch?.missing) ? props.ioBranch.missing : []),
  ];
  return [...new Set(values.filter(Boolean))];
});

const branchEvidence = computed(() => [
  ...(Array.isArray(props.connectionBranch?.evidence)
    ? props.connectionBranch.evidence
    : []),
  ...(Array.isArray(props.ioBranch?.evidence) ? props.ioBranch.evidence : []),
]);

function evidenceCodes(bucket, role) {
  const values = [
    ...(Array.isArray(connection.value?.evidence?.[bucket])
      ? connection.value.evidence[bucket]
      : []),
    ...(Array.isArray(io.value?.evidence?.[bucket]) ? io.value.evidence[bucket] : []),
  ];
  for (const item of branchEvidence.value) {
    if (role && item?.role !== role) {
      continue;
    }
    if (item?.code) {
      values.push(item.code);
    }
  }
  return [...new Set(values.filter(Boolean))].map(evidenceLabel);
}

const factItems = computed(() => evidenceCodes("facts", "fact"));
const inferenceItems = computed(() => evidenceCodes("inferences", "inference"));
const counterItems = computed(() =>
  evidenceCodes("counterevidence", "counterevidence"),
);

const sourceLimitations = computed(() => {
  const values = [];
  const globalState = connection.value?.sources?.global_status;
  const ioState = io.value?.sources?.innodb_io || ioReport.value?.source;
  if (globalState && globalState !== "available") {
    values.push(`全局状态${sourceLabel(globalState)}`);
  }
  if (ioState && ioState !== "available") {
    values.push(`I/O 来源${sourceLabel(ioState)}`);
  }
  return [...new Set(values)];
});

const ioState = computed(() => ioReport.value?.state || "");
const connectionAbnormal = computed(() => {
  const value = connectionReport.value;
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
const ioAbnormal = computed(
  () =>
    Boolean(ioReport.value?.synchronized_evidence) ||
    ioState.value === "elevated" ||
    props.ioBranch?.status === "confirmed",
);
const statusLabel = computed(() => {
  if (!connection.value && !io.value) {
    return "无快照";
  }
  if (ioAbnormal.value && connectionAbnormal.value) {
    return "连接与 I/O 压力";
  }
  if (ioAbnormal.value) {
    return "I/O 压力";
  }
  if (connectionAbnormal.value) {
    return "连接压力";
  }
  if (
    ["restricted", "unavailable", "counter_regression", "sampling_gap", "server_restarted"].includes(
      ioState.value,
    ) ||
    missingItems.value.length > 0 ||
    sourceLimitations.value.length > 0
  ) {
    return "观测受限";
  }
  return "信号可见";
});
const statusClass = computed(() => {
  if (!connection.value && !io.value) {
    return "unknown";
  }
  if (ioAbnormal.value || connectionAbnormal.value) {
    return "alert";
  }
  if (
    missingItems.value.length > 0 ||
    sourceLimitations.value.length > 0 ||
    ioState.value === "restricted"
  ) {
    return "restricted";
  }
  return "normal";
});
const capturedAt = computed(
  () => io.value?.captured_at || connection.value?.captured_at || null,
);
const ioQualityStatus = computed(
  () => ioReport.value?.quality?.status || io.value?.quality?.status || "",
);
const ioSources = computed(
  () => io.value?.sources?.innodb_io || ioReport.value?.source || "",
);
</script>

<template>
  <div class="connection-io-panel">
    <header class="connection-io-heading">
      <div>
        <p class="section-label">
          <Database :size="14" aria-hidden="true" />
          CONNECTION / I/O
        </p>
        <h3>数据库连接与 I/O 压力</h3>
      </div>
      <span class="connection-io-status" :class="`connection-io-status-${statusClass}`">
        {{ statusLabel }}
      </span>
    </header>

    <div class="connection-io-columns">
      <section class="connection-io-section">
        <header class="connection-io-section-heading">
          <h4>数据库连接</h4>
          <span>{{ connectionBranch ? branchStatusLabel(connectionBranch.status) : "数据库侧" }}</span>
        </header>
        <dl class="connection-io-metrics">
          <div v-for="item in connectionMetrics" :key="`connection-${item.label}`">
            <dt>{{ item.label }}</dt>
            <dd>{{ item.value }}</dd>
          </div>
        </dl>
      </section>

      <section class="connection-io-section">
        <header class="connection-io-section-heading">
          <h4>InnoDB 可观测 I/O</h4>
          <span>
            {{ ioBranch ? `${branchStatusLabel(ioBranch.status)} · ` : "" }}{{ stateLabel(ioState) }}
          </span>
        </header>
        <dl class="connection-io-metrics">
          <div v-for="item in ioMetrics" :key="`io-${item.label}`">
            <dt>{{ item.label }}</dt>
            <dd>{{ item.value }}</dd>
          </div>
        </dl>
        <p class="connection-io-quality">
          I/O 质量 {{ qualityLabel(ioQualityStatus) }}
          · 来源 {{ sourceLabel(ioSources) }}
          · 同步证据 {{ ioReport?.synchronized_evidence ? "是" : "否" }}
        </p>
      </section>
    </div>

    <section
      v-if="
        factItems.length ||
        inferenceItems.length ||
        counterItems.length ||
        missingItems.length ||
        sourceLimitations.length
      "
      class="connection-io-evidence"
    >
      <header class="connection-io-section-heading">
        <h4>证据与限制</h4>
        <span>
          <Clock3 :size="12" aria-hidden="true" />
          {{ formatDateTime(capturedAt) }}
        </span>
      </header>
      <div class="connection-io-evidence-grid">
        <div>
          <strong>事实</strong>
          <p v-if="factItems.length">{{ factItems.join(" · ") }}</p>
          <p v-else>无记录</p>
        </div>
        <div>
          <strong>推断</strong>
          <p v-if="inferenceItems.length">{{ inferenceItems.join(" · ") }}</p>
          <p v-else>无记录</p>
        </div>
        <div>
          <strong>反证</strong>
          <p v-if="counterItems.length">{{ counterItems.join(" · ") }}</p>
          <p v-else>无记录</p>
        </div>
        <div>
          <strong>缺失与限制</strong>
          <ul v-if="missingItems.length || sourceLimitations.length">
            <li v-for="item in missingItems" :key="item">{{ missingLabel(item) }}</li>
            <li v-for="item in sourceLimitations" :key="item">{{ item }}</li>
          </ul>
          <p v-else>无记录</p>
        </div>
      </div>
    </section>

    <p class="connection-io-boundary">
      <CircleAlert :size="14" aria-hidden="true" />
      仅数据库侧信号：不推断应用取连接超时，不归因具体 SQL。
    </p>
  </div>
</template>
