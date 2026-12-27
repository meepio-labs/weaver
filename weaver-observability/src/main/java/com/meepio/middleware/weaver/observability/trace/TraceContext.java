package com.meepio.middleware.weaver.observability.trace;

/**
 * 注册中心热路径日志/链路追踪的结构化字段格式化工具。
 *
 * <p>统一输出字段顺序：nodeId、traceId、service、action，便于日志检索与链路串联；
 * 缺失值统一输出 "-"，避免日志解析断列。</p>
 */
public final class TraceContext {
    private TraceContext() {
    }

    /**
     * 格式化一行结构化上下文。
     *
     * @param nodeId     当前节点 ID，可为 null
     * @param traceId    请求/链路追踪 ID，可为 null
     * @param serviceKey 服务 key 字符串，可为 null
     * @param action     操作名（如 register/heartbeat/deregister），可为 null
     * @return 形如 {@code nodeId=... traceId=... service=... action=...} 的字符串
     */
    public static String format(String nodeId, String traceId, String serviceKey, String action) {
        return "nodeId=" + safe(nodeId) + " traceId=" + safe(traceId) + " service=" + safe(serviceKey)
                + " action=" + safe(action);
    }

    /** null 归一化为占位符 "-"，避免输出 "null" 字面量干扰检索。 */
    private static String safe(String value) {
        return value == null ? "-" : value;
    }
}
