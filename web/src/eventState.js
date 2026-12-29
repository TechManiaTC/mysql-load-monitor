export const NO_EVENT_ID = "no-event";

export function isNoEventId(value) {
  return value === NO_EVENT_ID;
}

export function resolveEmptyEventState(view, instanceId = "") {
  const scoped = String(instanceId ?? "").trim() !== "";
  if (view === "replay") {
    return {
      kind: "empty",
      title: scoped ? "当前实例暂无可回放事件" : "暂无可回放事件",
      message: "当前没有已确认的异常事件，无法进入现场回放。",
      retry: false,
    };
  }
  return {
    kind: "empty",
    title: scoped ? "当前实例暂无异常事件" : "暂无异常事件",
    message: "当前没有可诊断的已确认事件或未确认观察。",
    retry: false,
  };
}

export function classifyEventFailure(
  error,
  fallback = "无法读取事件",
) {
  const status = Number(error?.status) || 0;
  const code = String(error?.code || "");
  if (status === 403) {
    return {
      kind: "permission",
      title: "无权访问该事件",
      message: "当前账号没有读取该实例事件的权限，页面保持在当前地址。",
      retry: false,
    };
  }
  if (status === 404 || code === "event_not_found") {
    return {
      kind: "not_found",
      title: "未找到该事件",
      message: "该事件编号不存在，或当前范围内没有对应记录；未跳转到其他事件。",
      retry: false,
    };
  }
  if (status === 409 && code === "event_not_confirmed") {
    return {
      kind: "unconfirmed",
      title: "事件尚未确认",
      message: "当前只有异常观察现场，尚未生成可定位的已确认事件。",
      retry: false,
    };
  }
  if (status === 409 || code === "instance_mismatch") {
    return {
      kind: "instance_mismatch",
      title: "事件与实例不匹配",
      message: "当前地址中的实例与事件记录不一致，页面没有切换到其他实例。",
      retry: false,
    };
  }
  if (
    status === 410 ||
    code === "window_expired" ||
    code === "event_expired"
  ) {
    return {
      kind: "expired",
      title:
        code === "window_expired"
          ? "现场窗口已过期"
          : "事件现场已过期",
      message: "该事件的现场证据已超过保留期，无法继续定位或回放。",
      retry: false,
    };
  }
  if (status === 400) {
    return {
      kind: "invalid_query",
      title: "链接参数无效",
      message: "当前事件定位参数不被接受，页面保持在当前安全地址。",
      retry: false,
    };
  }
  return {
    kind: "unavailable",
    title: fallback,
    message: "服务暂时无法返回该事件，请稍后重试。",
    retry: true,
  };
}

export function resolveEventRecordFailure(detail, requestedInstance) {
  const eventInstance =
    detail?.event?.instance_id ||
    detail?.observation?.instance_id ||
    detail?.current?.instance_id ||
    "";
  if (
    requestedInstance &&
    eventInstance &&
    requestedInstance !== eventInstance
  ) {
    return {
      kind: "instance_mismatch",
      title: "事件与实例不匹配",
      message: "当前地址中的实例与事件记录不一致，页面没有切换到其他实例。",
      retry: false,
    };
  }
  if (!detail?.confirmed && !detail?.observation) {
    return {
      kind: "empty_record",
      title: "事件记录为空",
      message: "当前编号没有可显示的事件或观察记录，页面保持在当前地址。",
      retry: false,
    };
  }
  return null;
}

export function resolveReplayWindowFailure(document) {
  if (
    !document ||
    document.state === "unavailable" ||
    !Array.isArray(document.tracks) ||
    document.tracks.length === 0
  ) {
    return {
      kind: "window_empty",
      title: "现场窗口无可用记录",
      message: "该事件当前没有可回放的时间窗记录，页面保持在当前地址。",
      retry: false,
    };
  }
  return null;
}

export function eventPrimaryPanel(symptom) {
  if (symptom === "lock") {
    return "lock";
  }
  if (symptom === "connection" || symptom === "io") {
    return "connection";
  }
  if (symptom === "app_pool" || symptom === "app_threads") {
    return "application";
  }
  return "cpu";
}
