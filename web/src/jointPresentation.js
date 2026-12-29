const orderLabels = {
  database_first: "数据库锁链先出现",
  application_first: "应用先出现",
  unknown: "先后未知",
};

const confidenceLabels = {
  medium: "中",
  low: "低",
  unknown: "未知",
};

const conclusionLabels = {
  lock_blocking_may_slow_connection_turnover:
    "锁阻塞可能拖慢连接周转",
  database_lock_precedes_application_queue:
    "数据库锁链先于应用排队",
  application_queue_precedes_database_lock:
    "应用排队先于数据库锁链",
  application_pool_wait_cause_unknown:
    "应用取连接受阻，原因未知",
  application_threads_pressure_cause_unknown:
    "应用请求线程压力，原因未知",
  temporal_order_unknown: "两侧先后未知",
  application_evidence_unavailable: "应用观测不可用",
  database_lock_evidence_unavailable: "数据库锁链证据不可用",
};

const sideLabels = {
  database: "数据库",
  application: "应用",
};

const sideStateLabels = {
  available: "可用",
  partial: "部分可用",
  unavailable: "不可用",
  disabled: "已关闭",
  not_provided: "未提供",
};

const signalLabels = {
  lock_chain: "数据库锁链",
  pool_pending: "连接池等待",
  request_threads: "请求线程",
  http: "HTTP",
  jvm: "JVM 与应用进程",
};

const intervalKindLabels = {
  occurrence: "可能发生区间",
  abnormal: "异常区间",
  observation: "观测区间",
};

const markerKindLabels = {
  possible_causal: "可能因果",
  order_unknown: "先后未知",
  database_abnormal: "数据库锁链异常",
  application_abnormal: "应用异常",
  recovery: "恢复观测",
};

const evidenceLabels = {
  database_lock_chain_observed: "观察到数据库锁链",
  application_pool_pending_observed: "观察到连接池等待",
  database_lock_wait_cleared: "数据库锁等待已清除",
  application_pool_pending_cleared: "连接池等待已消退",
  application_pool_pending_cleared_after_unlock:
    "解锁后连接池等待消退",
  application_pool_binding_matched: "绑定池映射已匹配",
  application_pool_binding_unconfirmed: "绑定池映射未确认",
  application_threads_pressure_observed: "观察到请求线程压力",
  lock_blocking_may_slow_connection_turnover:
    "锁阻塞可能拖慢连接周转",
  database_lock_precedes_application_queue:
    "数据库锁链先于应用排队",
  application_queue_precedes_database_lock:
    "应用排队先于数据库锁链",
  application_pool_wait_cause_unknown: "应用取连接受阻，原因未知",
  application_threads_pressure_cause_unknown:
    "应用请求线程压力，原因未知",
  temporal_order_unknown: "两侧先后未知",
  temporal_order_overlap: "两侧可能发生区间重叠",
  temporal_order_unavailable: "无法确定两侧先后",
  prior_value_unavailable: "缺少前值",
  database_sampling_gap: "数据库采样中断或空洞",
  application_sampling_gap: "应用采样中断或空洞",
  capture_generation_changed: "跨采集代次",
  database_generation_changed: "数据库代次变化",
  application_generation_changed: "应用代次变化",
  clock_unalignable: "单调时钟无法对齐",
  database_lock_chain_unresolved: "数据库锁链未完整解析",
  lock_unlock_unobserved: "尚未观察到数据库锁解除",
  application_queue_recovery_unobserved: "尚未观察连接池等待消退",
  application_thread_recovery_unobserved: "尚未观察请求线程恢复",
  application_queue_persisted_after_unlock: "解锁后连接池等待仍未消退",
  application_pool_persisted_after_unlock: "解锁后连接池等待仍未消退",
  application_pool_cleared_before_unlock: "连接池等待先于解锁消退",
  causal_mechanism_not_directly_observed: "因果机制未直接观测",
  database_lock_evidence_not_provided: "数据库锁链证据未提供",
  database_lock_evidence_unavailable: "数据库锁链证据不可用",
  database_evidence_unavailable: "数据库证据不可用",
  database_cause_not_established: "数据库侧原因证据不足",
  application_evidence_not_provided: "应用证据未提供",
  application_evidence_unavailable: "应用证据不可用",
  application_disabled: "应用监控已关闭",
  application_timeout: "应用探测超时",
  application_permission_denied: "应用探测权限拒绝",
  application_response_too_large: "应用响应过大",
  application_redirect_blocked: "应用端点拒绝重定向",
  application_health_only: "应用仅开放健康检查",
  application_unavailable: "应用探测不可用",
  application_freshness_interrupted: "应用观测中断",
  application_freshness_stale: "应用观测过期",
  application_hikari_never_available: "连接池指标从未可用",
  application_hikari_missing: "连接池指标缺失",
  application_hikari_unavailable: "连接池指标不可用",
  application_hikari_freshness_never_available: "连接池从未可用",
  application_hikari_freshness_stale: "连接池指标过期",
  application_hikari_freshness_interrupted: "连接池采集中断",
  application_pool_mapping_ambiguous: "连接池映射不明确",
  application_pool_mapping_unmatched: "连接池未匹配",
  application_pool_missing: "绑定池缺失",
  application_binding_mismatch: "目标库绑定不一致",
  application_binding_changed: "应用绑定变化",
  application_metrics_incomplete: "指标缺项",
  application_monotonic_regression: "应用单调时钟回退",
  application_counter_regressed: "应用计数回退",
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
  application_jvm_missing: "JVM 指标缺失",
  application_jvm_unavailable: "JVM 指标不可用",
  application_jvm_freshness_never_available: "JVM 从未可用",
  application_jvm_freshness_stale: "JVM 指标过期",
  application_jvm_freshness_interrupted: "JVM 采集中断",
};

function labelFrom(map, value, fallback) {
  if (!value) {
    return fallback;
  }
  return map[value] || value;
}

export function jointOrderLabel(value) {
  return labelFrom(orderLabels, value, "先后未知");
}

export function jointConfidenceLabel(value) {
  return labelFrom(confidenceLabels, value, "未知");
}

export function jointConclusionLabel(value) {
  return labelFrom(conclusionLabels, value, "两侧先后未知");
}

export function jointSideLabel(value) {
  return labelFrom(sideLabels, value, "未知侧");
}

export function jointSideStateLabel(value) {
  return labelFrom(sideStateLabels, value, "未知");
}

export function jointSignalLabel(value) {
  return labelFrom(signalLabels, value, "联合信号");
}

export function jointIntervalKindLabel(value) {
  return labelFrom(intervalKindLabels, value, "时间范围");
}

export function jointMarkerKindLabel(value) {
  return labelFrom(markerKindLabels, value, "联合标记");
}

export function jointEvidenceLabel(value) {
  return labelFrom(evidenceLabels, value, "联合证据");
}
