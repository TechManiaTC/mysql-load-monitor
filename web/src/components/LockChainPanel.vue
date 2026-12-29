<script setup>
import { computed } from "vue";
import { ArrowRight, CircleAlert, Clock3, Database } from "@lucide/vue";

const props = defineProps({
  snapshot: {
    type: Object,
    default: null,
  },
  history: {
    type: Object,
    default: null,
  },
  branch: {
    type: Object,
    default: null,
  },
});

const current = computed(
  () => props.snapshot || props.history?.selected || props.history?.latest || null,
);
const rowLocks = computed(() => current.value?.row_locks || {});
const chains = computed(() =>
  Array.isArray(rowLocks.value.chains) ? rowLocks.value.chains : [],
);
const blockers = computed(() =>
  Array.isArray(rowLocks.value.blockers) ? rowLocks.value.blockers : [],
);
const unresolved = computed(() =>
  Array.isArray(rowLocks.value.unresolved) ? rowLocks.value.unresolved : [],
);
const transactionsByID = computed(() => {
  const result = new Map();
  const values = Array.isArray(current.value?.transactions)
    ? current.value.transactions
    : [];
  for (const transaction of values) {
    if (transaction?.id) {
      result.set(transaction.id, transaction);
    }
  }
  return result;
});
const metadataCandidates = computed(() => {
  const objects = Array.isArray(current.value?.metadata?.objects)
    ? current.value.metadata.objects
    : [];
  return objects.filter(
    (object) => Array.isArray(object?.pending) && object.pending.length > 0,
  );
});
const missing = computed(() => {
  const values = [
    ...(Array.isArray(props.history?.missing) ? props.history.missing : []),
    ...(Array.isArray(current.value?.quality?.missing)
      ? current.value.quality.missing
      : []),
    ...(Array.isArray(current.value?.evidence?.missing)
      ? current.value.evidence.missing
      : []),
  ];
  return [...new Set(values.filter(Boolean))];
});
const sourceLimitations = computed(() => {
  const sources = current.value?.sources || {};
  const labels = {
    partial: "部分可见",
    unavailable: "不可用",
    permission_denied: "权限拒绝",
    timeout: "超时",
    disabled: "已关闭",
  };
  return [
    ["全局状态", sources.global_status],
    ["事务表", sources.innodb_transactions],
    ["锁等待表", sources.innodb_lock_waits],
    ["进程列表", sources.processlist],
    ["元数据锁表", sources.metadata_locks],
  ]
    .filter(([, state]) => state && state !== "available")
    .map(([name, state]) => `${name}${labels[state] || state}`);
});
const currentWaitCount = computed(() => {
  const value = rowLocks.value.innodb_row_lock_current_waits;
  return value === null || value === undefined ? "未知" : formatInteger(value);
});
const hasResolvedChain = computed(
  () => chains.value.length > 0 || blockers.value.length > 0,
);
const statusLabel = computed(() => {
  if (!current.value) {
    return "无快照";
  }
  if (hasResolvedChain.value) {
    return "已还原";
  }
  if (unresolved.value.length > 0) {
    return "部分未解析";
  }
  if (
    rowLocks.value.innodb_row_lock_current_waits !== null &&
    rowLocks.value.innodb_row_lock_current_waits !== undefined &&
    Number(rowLocks.value.innodb_row_lock_current_waits) > 0
  ) {
    return "仅可见等待";
  }
  if (
    rowLocks.value.innodb_row_lock_current_waits !== null &&
    rowLocks.value.innodb_row_lock_current_waits !== undefined
  ) {
    return "无可见阻塞";
  }
  return "阻塞链未知";
});
const statusClass = computed(() => {
  if (!current.value) {
    return "unknown";
  }
  if (hasResolvedChain.value) {
    return "resolved";
  }
  if (unresolved.value.length > 0) {
    return "partial";
  }
  if (
    rowLocks.value.innodb_row_lock_current_waits === null ||
    rowLocks.value.innodb_row_lock_current_waits === undefined
  ) {
    return "unknown";
  }
  return "empty";
});

const branchStatusLabels = {
  pending: "观察中",
  confirmed: "已确认",
  recovered: "已恢复",
  short_peak: "短峰未确认",
};
const connectionLabels = {
  idle: "空闲连接",
  active: "活跃连接",
  unknown: "连接状态未知",
};
const unresolvedReasonLabels = {
  cycle: "等待环",
  missing_transaction_node: "快照中缺少事务节点",
  transaction_snapshot_unavailable: "事务快照不可用",
  lock_wait_edges_unavailable: "锁等待边不可用",
  wait_edge_not_visible: "等待边不可见",
  connection_mapping_incomplete: "连接映射不完整",
};
const missingLabels = {
  global_status_unavailable: "全局状态不可用",
  global_status_permission_denied: "全局状态权限拒绝",
  global_status_timeout: "全局状态超时",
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
  innodb_row_lock_current_waits_unavailable: "缺少当前等待计数",
  connection_mapping_incomplete: "连接映射不完整",
  server_generation_unavailable: "数据库代次不可用",
  sampling_gap: "采样存在空洞",
  monotonic_regression: "单调时钟回退",
  server_generation_changed: "数据库代次变化",
  connection_refusal_counter_regression: "连接计数回退",
};

function formatInteger(value) {
  const number = Number(value);
  if (!Number.isFinite(number)) {
    return "未知";
  }
  return new Intl.NumberFormat("zh-CN", {
    maximumFractionDigits: 0,
  }).format(number);
}

function formatDuration(value) {
  const number = Number(value);
  if (!Number.isFinite(number) || number < 0) {
    return "未知";
  }
  if (number < 1_000_000) {
    return `${Math.round(number / 1000)} μs`;
  }
  const milliseconds = number / 1_000_000;
  if (milliseconds < 1000) {
    return `${new Intl.NumberFormat("zh-CN", {
      maximumFractionDigits: 1,
    }).format(milliseconds)} ms`;
  }
  const seconds = milliseconds / 1000;
  if (seconds < 60) {
    return `${new Intl.NumberFormat("zh-CN", {
      maximumFractionDigits: 2,
    }).format(seconds)} 秒`;
  }
  const wholeSeconds = Math.floor(seconds);
  return `${Math.floor(wholeSeconds / 60)} 分 ${wholeSeconds % 60} 秒`;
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

function branchStatusLabel(value) {
  return branchStatusLabels[value] || value || "未知";
}

function connectionLabel(value) {
  return connectionLabels[value] || connectionLabels.unknown;
}

function unresolvedReasonLabel(value) {
  return unresolvedReasonLabels[value] || value || "未知原因";
}

function missingLabel(value) {
  return missingLabels[value] || value || "未知缺失";
}

function chainNodes(chain) {
  const path = Array.isArray(chain?.path) ? chain.path : [];
  return path.map((transactionID, index) => {
    const transaction = transactionsByID.value.get(transactionID) || {};
    const terminal = index === path.length - 1;
    const first = index === 0;
    const connectionState = terminal
      ? transaction.connection_state || chain.terminal_connection_state
      : transaction.connection_state;
    let role = "阻塞事务";
    let roleClass = "blocker";
    if (first) {
      role = "等待事务";
      roleClass = "waiting";
    } else if (terminal) {
      role = "持锁事务";
      roleClass = "holder";
    }
    let detail = connectionLabel(connectionState);
    if (first && transaction.wait_duration_ns !== null && transaction.wait_duration_ns !== undefined) {
      detail = `等待 ${formatDuration(transaction.wait_duration_ns)}`;
    } else if (terminal && connectionState === "idle") {
      detail = "空闲连接仍持有锁";
    } else if (!first && !terminal && transaction.state === "lock_wait") {
      detail = `中间等待 · ${connectionLabel(connectionState)}`;
    } else if (!transactionsByID.value.has(transactionID)) {
      detail = "事务快照缺失";
    }
    return {
      id: transactionID,
      role,
      roleClass,
      detail,
    };
  });
}

function blockerStateLabel(blocker) {
  if (blocker.connection_state === "idle") {
    return "空闲连接仍阻塞";
  }
  return connectionLabel(blocker.connection_state);
}

function metadataObjectLabel(object) {
  if (object.schema && object.name) {
    return `${object.schema}.${object.name}`;
  }
  if (object.name) {
    return object.name;
  }
  if (object.opaque_id) {
    return object.opaque_id;
  }
  return object.object_type || "未知对象";
}

function metadataPendingSummary(object) {
  return (Array.isArray(object.pending) ? object.pending : [])
    .map(
      (item) =>
        `${item.lock_type || "未知"} ${item.lock_duration || "未知"} × ${formatInteger(item.count)}`,
    )
    .join(" · ");
}
</script>

<template>
  <div class="lock-panel">
    <header class="lock-heading">
      <div>
        <p class="section-label">
          <Database :size="14" aria-hidden="true" />
          LOCK CHAIN
        </p>
        <h3>阻塞链</h3>
      </div>
      <span class="lock-status" :class="`lock-status-${statusClass}`">
        {{ statusLabel }}
      </span>
    </header>

    <dl class="lock-overview">
      <div>
        <dt>可见等待</dt>
        <dd>{{ currentWaitCount }}</dd>
      </div>
      <div>
        <dt>阻塞事务</dt>
        <dd>{{ blockers.length }}</dd>
      </div>
      <div>
        <dt>分支状态</dt>
        <dd>{{ branch ? branchStatusLabel(branch.status) : "未单独分列" }}</dd>
      </div>
      <div>
        <dt>锁快照</dt>
        <dd>
          <Clock3 :size="12" aria-hidden="true" />
          {{ formatDateTime(current?.captured_at) }}
        </dd>
      </div>
    </dl>

    <section v-if="chains.length > 0" class="lock-section">
      <header class="lock-section-heading">
        <h4>等待链</h4>
        <span>等待方 → 阻塞事务 → 末端持锁事务</span>
      </header>
      <div class="lock-chain-list">
        <article
          v-for="(chain, chainIndex) in chains"
          :key="`${chain.waiting_transaction_id}-${chain.terminal_transaction_id}-${chainIndex}`"
          class="lock-chain-row"
        >
          <div class="lock-chain-path">
            <template
              v-for="(node, nodeIndex) in chainNodes(chain)"
              :key="`${chainIndex}-${node.id}-${nodeIndex}`"
            >
              <div class="lock-node" :class="`lock-node-${node.roleClass}`">
                <span>{{ node.role }}</span>
                <code>{{ node.id }}</code>
                <small>{{ node.detail }}</small>
              </div>
              <ArrowRight
                v-if="nodeIndex < (chain.path?.length || 0) - 1"
                class="lock-arrow"
                :size="16"
                aria-hidden="true"
              />
            </template>
          </div>
        </article>
      </div>
    </section>

    <section v-if="blockers.length > 0" class="lock-section">
      <header class="lock-section-heading">
        <h4>阻塞事务</h4>
        <span>按受阻事务数与最长等待排序</span>
      </header>
      <div class="lock-blocker-list">
        <article
          v-for="(blocker, index) in blockers"
          :key="`${blocker.transaction_id}-${index}`"
          class="lock-blocker-row"
        >
          <span class="lock-rank">#{{ index + 1 }}</span>
          <code>{{ blocker.transaction_id }}</code>
          <span>{{ blockerStateLabel(blocker) }}</span>
          <span>阻挡 {{ formatInteger(blocker.blocked_count) }} 个事务</span>
          <span>最长等待 {{ formatDuration(blocker.max_wait_duration_ns) }}</span>
        </article>
      </div>
    </section>

    <div v-if="!chains.length && !blockers.length" class="lock-unknown-state">
      <CircleAlert :size="20" aria-hidden="true" />
      <div>
        <strong>阻塞链未知</strong>
        <p v-if="unresolved.length > 0">
          仅观察到未解析关系，不指定持锁者。
        </p>
        <p v-else>
          未获得可用的等待方到持锁事务路径。
        </p>
      </div>
    </div>

    <section v-if="unresolved.length > 0" class="lock-section lock-unresolved">
      <header class="lock-section-heading">
        <h4>未解析</h4>
        <span>{{ unresolved.length }} 项</span>
      </header>
      <ul>
        <li
          v-for="(item, index) in unresolved"
          :key="`${item.waiting_transaction_id}-${item.reason}-${index}`"
        >
          <strong>{{ unresolvedReasonLabel(item.reason) }}</strong>
          <code>{{ (item.path || []).join(" → ") || item.waiting_transaction_id }}</code>
        </li>
      </ul>
    </section>

    <section v-if="metadataCandidates.length > 0" class="lock-section lock-metadata">
      <header class="lock-section-heading">
        <h4>元数据锁候选</h4>
        <span class="lock-candidate-badge">仅候选</span>
      </header>
      <p class="lock-limitation">兼容性与队列顺序未评估</p>
      <ul>
        <li
          v-for="(object, index) in metadataCandidates"
          :key="`${object.object_type}-${object.schema}-${object.name}-${object.opaque_id}-${index}`"
        >
          <strong>{{ metadataObjectLabel(object) }}</strong>
          <span>{{ object.object_type || "对象" }}</span>
          <code>{{ metadataPendingSummary(object) }}</code>
        </li>
      </ul>
    </section>

    <div v-if="missing.length > 0 || sourceLimitations.length > 0" class="lock-missing">
      <strong>缺失与限制</strong>
      <ul>
        <li v-for="item in missing" :key="item">{{ missingLabel(item) }}</li>
        <li v-for="item in sourceLimitations" :key="item">{{ item }}</li>
      </ul>
    </div>
  </div>
</template>
