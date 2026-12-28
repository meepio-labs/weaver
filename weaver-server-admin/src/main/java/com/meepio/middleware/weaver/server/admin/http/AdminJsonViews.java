package com.meepio.middleware.weaver.server.admin.http;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meepio.middleware.weaver.server.admin.audit.AdminAuditRecord;
import com.meepio.middleware.weaver.server.admin.cluster.ClusterOverview;
import com.meepio.middleware.weaver.server.admin.cluster.MemberView;
import com.meepio.middleware.weaver.server.admin.cluster.RaftOverview;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminReadResult;
import com.meepio.middleware.weaver.server.admin.cp.CpAdminWriteResult;
import com.meepio.middleware.weaver.server.admin.instance.InstanceView;
import com.meepio.middleware.weaver.server.admin.instance.InstanceViewMode;
import com.meepio.middleware.weaver.server.admin.metrics.MetricView;
import com.meepio.middleware.weaver.server.admin.push.PushStatusView;
import com.meepio.middleware.weaver.server.admin.query.PageResult;
import com.meepio.middleware.weaver.server.admin.service.ServiceId;
import com.meepio.middleware.weaver.server.admin.service.ServiceSummary;
import com.meepio.middleware.weaver.server.admin.session.SessionView;
import com.meepio.middleware.weaver.server.admin.sync.SyncActionResult;
import com.meepio.middleware.weaver.server.admin.sync.SyncStatusView;

import java.io.IOException;
import java.util.Base64;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * 管理 HTTP 的 JSON 编解码与视图投影器：集中管理请求体解析、响应信封序列化以及各领域视图到 JSON 的稳定投影。
 *
 * <p>为什么不用 Jackson 直接序列化领域视图：</p>
 * <ul>
 *   <li>管理面必须显式区分「业务合并视图」与「内部调试视图」：{@link InstanceViewMode#CLIENT_MERGED}
 *       只能输出业务可见字段，{@code sourceNodeId/epoch/seq/sessionId/健康 overlay 明细/墓碑} 等字段
 *       只能出现在 {@link InstanceViewMode#INTERNAL_DEBUG}，由本类统一做白名单投影，避免端口误传导致泄漏；</li>
 *   <li>字段顺序、空值表现与命名属于对外契约，集中投影可避免领域模型字段调整时无意破坏管理 API；</li>
 *   <li>不把 Jackson 注解扩散到领域模型，保持领域模块零 JSON 依赖（设计 §20.1.1）。</li>
 * </ul>
 *
 * <p>线程安全：{@link ObjectMapper} 配置完成后只读使用，线程安全；本类无可变状态，可在管理线程池共享。</p>
 *
 * @since 0.1.0
 */
public final class AdminJsonViews {
    /** JSON 编解码器：构造时配置严格解析，运行期只读共享。 */
    private final ObjectMapper mapper;

    /**
     * 构造视图投影器。
     *
     * <p>启用 {@link DeserializationFeature#FAIL_ON_TRAILING_TOKENS}，避免请求体在合法 JSON 后夹带垃圾内容
     * 被静默忽略；请求体解析方法还会显式检查解析器尾随 token，双保险保证“单对象”语义。</p>
     */
    public AdminJsonViews() {
        this.mapper = new ObjectMapper();
        this.mapper.configure(DeserializationFeature.FAIL_ON_TRAILING_TOKENS, true);
    }

    // ------------------------------------------------------------------
    // 请求解析
    // ------------------------------------------------------------------

    /**
     * 把请求体字节解析为 JSON 对象，拒绝空体、非法 JSON、非对象根节点与尾随内容。
     *
     * @param body 请求体字节，可为 null
     * @return 解析后的 JSON 对象节点
     * @throws IllegalArgumentException 请求体为空、不是单个合法 JSON 对象时
     */
    public ObjectNode parseObject(byte[] body) {
        if (body == null || body.length == 0) {
            throw new IllegalArgumentException("request body must not be empty");
        }
        try (JsonParser parser = mapper.getFactory().createParser(body)) {
            // 先读出唯一根节点，再显式确认后面没有第二个 token（尾随内容一律拒绝）。
            JsonNode node = mapper.readTree(parser);
            if (node == null || node.isMissingNode() || node.isNull() || !node.isObject()) {
                throw new IllegalArgumentException("request body must be a JSON object");
            }
            if (parser.nextToken() != null) {
                throw new IllegalArgumentException("request body must contain a single JSON object");
            }
            return (ObjectNode) node;
        } catch (IOException e) {
            // 不向调用方暴露解析器细节，避免泄露服务端实现信息。
            throw new IllegalArgumentException("invalid JSON request body", e);
        }
    }

    /**
     * 读取必填的嵌套 JSON 对象字段。
     *
     * @param object 父对象
     * @param field  字段名
     * @return 嵌套对象节点
     * @throws IllegalArgumentException 字段缺失、为 null 或不是对象时
     */
    public ObjectNode requiredObject(ObjectNode object, String field) {
        JsonNode node = object.get(field);
        if (node == null || node.isNull()) {
            throw new IllegalArgumentException(field + " is required");
        }
        if (!node.isObject()) {
            throw new IllegalArgumentException(field + " must be a JSON object");
        }
        return (ObjectNode) node;
    }

    /**
     * 读取必填文本字段，并做去空白、非空与最大长度校验。
     *
     * @param object    父对象
     * @param field     字段名
     * @param maxLength 允许的最大字符数（已去空白后计算）
     * @return 归一化后的文本
     * @throws IllegalArgumentException 字段缺失、非字符串、空白或超长时
     */
    public String requiredText(ObjectNode object, String field, int maxLength) {
        JsonNode node = object.get(field);
        if (node == null || node.isNull()) {
            throw new IllegalArgumentException(field + " is required");
        }
        if (!node.isTextual()) {
            throw new IllegalArgumentException(field + " must be a string");
        }
        String value = node.asText().trim();
        if (value.isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        if (value.length() > maxLength) {
            throw new IllegalArgumentException(field + " exceeds max length " + maxLength);
        }
        return value;
    }

    /**
     * 读取可选文本字段：缺失/null 返回空串，存在时必须是字符串且不超长。
     *
     * @param object    父对象
     * @param field     字段名
     * @param maxLength 允许的最大字符数
     * @return 去空白后的文本；缺失时为空串
     * @throws IllegalArgumentException 字段非字符串或超长时
     */
    public String optionalText(ObjectNode object, String field, int maxLength) {
        JsonNode node = object.get(field);
        if (node == null || node.isNull()) {
            return "";
        }
        if (!node.isTextual()) {
            throw new IllegalArgumentException(field + " must be a string");
        }
        String value = node.asText().trim();
        if (value.length() > maxLength) {
            throw new IllegalArgumentException(field + " exceeds max length " + maxLength);
        }
        return value;
    }

    /**
     * 读取可选布尔字段：缺失/null 返回默认值，存在时必须是严格布尔值（不接受字符串 "true"）。
     *
     * @param object       父对象
     * @param field        字段名
     * @param defaultValue 缺失时的默认值
     * @return 布尔值
     * @throws IllegalArgumentException 字段不是布尔类型时
     */
    public boolean optionalBoolean(ObjectNode object, String field, boolean defaultValue) {
        JsonNode node = object.get(field);
        if (node == null || node.isNull()) {
            return defaultValue;
        }
        if (!node.isBoolean()) {
            throw new IllegalArgumentException(field + " must be a boolean");
        }
        return node.booleanValue();
    }

    /**
     * 读取可选的 JSON 对象字段并转为普通 Map（供 CP 写端口使用）。
     *
     * <p>转换结果保持字段迭代顺序为 JSON 原文顺序，嵌套值递归转换为 Map/List/基本类型，
     * 便于后续计算请求哈希或交给 CP 视图层处理。</p>
     *
     * @param object 父对象
     * @param field  字段名
     * @return 字段缺失/null 时返回空 Map；否则返回普通 Map
     * @throws IllegalArgumentException 字段不是 JSON 对象时
     */
    public Map<String, Object> optionalObjectMap(ObjectNode object, String field) {
        JsonNode node = object.get(field);
        if (node == null || node.isNull()) {
            return Collections.emptyMap();
        }
        if (!node.isObject()) {
            throw new IllegalArgumentException(field + " must be a JSON object");
        }
        Map<String, Object> result = new LinkedHashMap<String, Object>();
        Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> entry = fields.next();
            // convertValue 会把 JsonNode 树转换成普通 Java 容器，避免把 Jackson 类型泄漏给领域端口。
            result.put(entry.getKey(), mapper.convertValue(entry.getValue(), Object.class));
        }
        return result;
    }

    // ------------------------------------------------------------------
    // 响应信封
    // ------------------------------------------------------------------

    /**
     * 把统一响应模型序列化为 JSON 信封字节。
     *
     * <p>信封字段顺序固定为 {@code code → message → requestId → retryable → [retryAfterMs] → [data]}，
     * 便于日志比对与测试断言；{@code retryAfterMs} 仅在大于 0 时输出，{@code data} 仅在非 null 时输出。</p>
     *
     * @param response 统一响应模型，不能为空
     * @return UTF-8 JSON 字节
     */
    public byte[] envelope(AdminHttpResponse response) {
        ObjectNode root = mapper.createObjectNode();
        root.put("code", response.code().name());
        root.put("message", response.message());
        root.put("requestId", response.requestId());
        root.put("retryable", response.retryable());
        if (response.retryAfterMs() > 0L) {
            root.put("retryAfterMs", response.retryAfterMs());
        }
        if (response.data() != null) {
            root.set("data", response.data());
        }
        try {
            return mapper.writeValueAsBytes(root);
        } catch (IOException e) {
            // 理论上写出到字节数组不会失败；若发生则属内部不可恢复错误。
            throw new IllegalStateException("failed to serialize admin response envelope", e);
        }
    }

    // ------------------------------------------------------------------
    // 领域视图投影
    // ------------------------------------------------------------------

    /**
     * 投影服务标识：固定输出 namespace / group / serviceName / path。
     *
     * @param service 服务标识，不能为空
     * @return JSON 对象节点
     */
    public ObjectNode serviceIdNode(ServiceId service) {
        ObjectNode node = mapper.createObjectNode();
        node.put("namespace", service.namespace());
        node.put("group", service.group());
        node.put("serviceName", service.serviceName());
        node.put("path", service.path());
        return node;
    }

    /**
     * 投影服务摘要视图（服务目录列表 / 详情共用）。
     *
     * @param summary 服务摘要，不能为空
     * @return JSON 对象节点
     */
    public ObjectNode serviceSummaryNode(ServiceSummary summary) {
        ObjectNode node = mapper.createObjectNode();
        node.set("service", serviceIdNode(summary.service()));
        node.put("apRev", summary.apRev());
        node.put("cpRev", summary.cpRev());
        node.put("instanceCount", summary.instanceCount());
        node.put("healthyCount", summary.healthyCount());
        node.put("unhealthyCount", summary.unhealthyCount());
        node.put("unknownCount", summary.unknownCount());
        node.put("tombstoneCount", summary.tombstoneCount());
        node.put("sourceCount", summary.sourceCount());
        return node;
    }

    /**
     * 投影分页结果：items + page + pageSize + total + hasMore。
     *
     * @param page     分页结果，不能为空
     * @param itemView 单条记录投影函数，不能为空
     * @param <T>      记录类型
     * @return JSON 对象节点
     */
    public <T> ObjectNode pageNode(PageResult<T> page, Function<T, JsonNode> itemView) {
        ObjectNode node = mapper.createObjectNode();
        ArrayNode items = node.putArray("items");
        for (T item : page.items()) {
            items.add(itemView.apply(item));
        }
        node.put("page", page.page());
        node.put("pageSize", page.pageSize());
        node.put("total", page.total());
        node.put("hasMore", page.hasMore());
        return node;
    }

    /**
     * 投影非分页列表：items + total（列表长度）。
     *
     * @param items    列表，可为 null（按空列表处理）
     * @param itemView 单条记录投影函数，不能为空
     * @param <T>      记录类型
     * @return JSON 对象节点
     */
    public <T> ObjectNode listNode(List<T> items, Function<T, JsonNode> itemView) {
        ObjectNode node = mapper.createObjectNode();
        ArrayNode array = node.putArray("items");
        if (items != null) {
            for (T item : items) {
                array.add(itemView.apply(item));
            }
        }
        node.put("total", array.size());
        return node;
    }

    /**
     * 投影实例视图，并按请求的视图模式执行字段白名单/脱敏。
     *
     * <p>关键规则：</p>
     * <ul>
     *   <li>{@link InstanceViewMode#CLIENT_MERGED}：只输出业务合并视图字段（端点、健康、权重、元数据、版本等），
     *       不输出 {@code sourceNodeId/epoch/seq/sessionId/healthSourceNodeId/healthProbeEpoch/healthProbeSeq}、
     *       墓碑字段与 {@code debugView} 标记；</li>
     *   <li>{@link InstanceViewMode#INTERNAL_DEBUG}：额外输出内部账本字段，并显式写入 {@code debugView=true}
     *       标注“调试视图”，提醒调用方不能作为业务路由依据。</li>
     * </ul>
     *
     * @param view 实例视图，不能为空
     * @param mode 请求的视图模式，不能为空
     * @return JSON 对象节点
     */
    public ObjectNode instanceNode(InstanceView view, InstanceViewMode mode) {
        ObjectNode node = mapper.createObjectNode();
        node.set("service", serviceIdNode(view.service()));
        node.put("host", view.host());
        node.put("port", view.port());
        node.put("instanceId", view.instanceId());
        node.put("durability", view.durability());
        node.put("health", view.health());
        node.put("weight", view.weight());
        node.put("enabled", view.enabled());
        node.put("ephemeralAlive", view.ephemeralAlive());
        ObjectNode metadata = node.putObject("metadata");
        for (Map.Entry<String, String> entry : view.metadata().entrySet()) {
            metadata.put(entry.getKey(), entry.getValue());
        }
        node.put("protocol", view.protocol());
        node.put("zone", view.zone());
        node.put("region", view.region());
        node.put("version", view.version());
        node.put("cluster", view.cluster());
        node.put("apRev", view.apRev());
        node.put("cpRev", view.cpRev());
        // 始终输出“当前请求实际使用的视图模式”，而不是盲目信任端口填写的 viewMode 字符串。
        node.put("viewMode", mode.name());
        node.put("capturedAtMs", view.capturedAtMs());
        if (mode == InstanceViewMode.INTERNAL_DEBUG) {
            node.put("debugView", true);
            node.put("sourceNodeId", view.sourceNodeId());
            node.put("epoch", view.epoch());
            node.put("seq", view.seq());
            node.put("sessionId", view.sessionId());
            node.put("healthSourceNodeId", view.healthSourceNodeId());
            node.put("healthProbeEpoch", view.healthProbeEpoch());
            node.put("healthProbeSeq", view.healthProbeSeq());
            node.put("deleted", view.deleted());
            node.put("deleteReason", view.deleteReason());
        }
        return node;
    }

    /**
     * 投影会话视图。本投影永不输出 resumeToken（领域视图本身就不包含该字段）。
     *
     * @param view 会话视图，不能为空
     * @return JSON 对象节点
     */
    public ObjectNode sessionNode(SessionView view) {
        ObjectNode node = mapper.createObjectNode();
        node.put("sessionId", view.sessionId());
        node.put("sourceNodeId", view.sourceNodeId());
        node.put("epoch", view.epoch());
        node.put("state", view.state());
        node.put("createdAtMs", view.createdAtMs());
        node.put("lastHeartbeatMs", view.lastHeartbeatMs());
        node.put("disconnectedAtMs", view.disconnectedAtMs());
        node.put("graceDeadlineMs", view.graceDeadlineMs());
        return node;
    }

    /**
     * 投影推送状态视图。
     *
     * @param view 推送状态视图，不能为空
     * @return JSON 对象节点
     */
    public ObjectNode pushStatusNode(PushStatusView view) {
        ObjectNode node = mapper.createObjectNode();
        node.put("subscriptionCount", view.subscriptionCount());
        node.put("subscribedServiceCount", view.subscribedServiceCount());
        node.put("pendingPushServices", view.pendingPushServices());
        node.put("sessionCount", view.sessionCount());
        node.put("capturedAtMs", view.capturedAtMs());
        return node;
    }

    /**
     * 投影集群总览视图（含嵌套 Raft 概览）。
     *
     * @param view 集群总览视图，不能为空
     * @return JSON 对象节点
     */
    public ObjectNode clusterOverviewNode(ClusterOverview view) {
        ObjectNode node = mapper.createObjectNode();
        node.put("localNodeId", view.localNodeId());
        node.put("localApEpoch", view.localApEpoch());
        node.put("localUpEpoch", view.localUpEpoch());
        node.put("localIncarnation", view.localIncarnation());
        node.put("clusterMode", view.clusterMode());
        node.put("memberCount", view.memberCount());
        node.put("aliveCount", view.aliveCount());
        node.put("suspectCount", view.suspectCount());
        node.put("deadCount", view.deadCount());
        RaftOverview raft = view.raft();
        if (raft == null) {
            node.putNull("raft");
        } else {
            ObjectNode raftNode = node.putObject("raft");
            raftNode.put("enabled", raft.enabled());
            raftNode.put("started", raft.started());
            raftNode.put("leader", raft.leader());
            raftNode.put("leaderId", raft.leaderId());
            raftNode.put("appliedIndex", raft.appliedIndex());
        }
        node.put("serviceCount", view.serviceCount());
        node.put("sessionCount", view.sessionCount());
        node.put("subscriptionCount", view.subscriptionCount());
        node.put("pendingPushServices", view.pendingPushServices());
        node.put("capturedAtMs", view.capturedAtMs());
        return node;
    }

    /**
     * 投影集群成员视图。
     *
     * @param view 成员视图，不能为空
     * @return JSON 对象节点
     */
    public ObjectNode memberNode(MemberView view) {
        ObjectNode node = mapper.createObjectNode();
        node.put("nodeId", view.nodeId());
        node.put("host", view.host());
        node.put("port", view.port());
        node.put("status", view.status());
        node.put("upEpoch", view.upEpoch());
        node.put("incarnation", view.incarnation());
        node.put("apEpoch", view.apEpoch());
        node.put("lastUpdateMs", view.lastUpdateMs());
        return node;
    }

    /**
     * 投影集群同步状态视图（per-source / per-service anchor 与同步状态机）。
     *
     * @param view 同步状态视图，不能为空
     * @return JSON 对象节点
     */
    public ObjectNode syncStatusNode(SyncStatusView view) {
        ObjectNode node = mapper.createObjectNode();
        node.put("sourceNodeId", view.sourceNodeId());
        node.set("service", serviceIdNode(view.service()));
        node.put("epoch", view.epoch());
        node.put("appliedSeq", view.appliedSeq());
        node.put("prunedThroughSeq", view.prunedThroughSeq());
        node.put("syncState", view.syncState());
        node.put("bufferedEvents", view.bufferedEvents());
        node.put("retries", view.retries());
        node.put("lastError", view.lastError());
        node.put("capturedAtMs", view.capturedAtMs());
        return node;
    }

    /**
     * 投影同步受控动作结果。
     *
     * @param result 动作结果，不能为空
     * @return JSON 对象节点
     */
    public ObjectNode syncActionResultNode(SyncActionResult result) {
        ObjectNode node = mapper.createObjectNode();
        node.put("action", result.action());
        node.set("service", serviceIdNode(result.service()));
        node.put("accepted", result.accepted());
        node.put("affectedPeers", result.affectedPeers());
        node.put("message", result.message());
        return node;
    }

    /**
     * 投影指标快照列表：items[{name,value}] + total + capturedAtMs。
     *
     * @param metrics      指标列表，可为 null（按空列表处理）
     * @param capturedAtMs 采集时间（由管理面注入时钟提供）
     * @return JSON 对象节点
     */
    public ObjectNode metricListNode(List<MetricView> metrics, long capturedAtMs) {
        ObjectNode node = mapper.createObjectNode();
        ArrayNode items = node.putArray("items");
        if (metrics != null) {
            for (MetricView metric : metrics) {
                ObjectNode item = items.addObject();
                item.put("name", metric.name());
                item.put("value", metric.value());
                item.put("type", metric.type());
            }
        }
        node.put("total", items.size());
        node.put("capturedAtMs", capturedAtMs);
        return node;
    }

    /**
     * 投影健康/就绪视图（供 {@code /healthz} 与 {@code /readyz} 返回）。
     *
     * @param view 健康视图，不能为空
     * @return JSON 对象节点：{@code nodeId/status/alive/ready/checks/capturedAtMs}
     */
    public ObjectNode healthNode(com.meepio.middleware.weaver.server.admin.health.HealthView view) {
        ObjectNode node = mapper.createObjectNode();
        node.put("nodeId", view.nodeId());
        node.put("status", view.status());
        node.put("alive", view.alive());
        node.put("ready", view.ready());
        ObjectNode checks = node.putObject("checks");
        for (Map.Entry<String, String> entry : view.checks().entrySet()) {
            checks.put(entry.getKey(), entry.getValue());
        }
        node.put("capturedAtMs", view.capturedAtMs());
        return node;
    }

    /**
     * 投影审计记录。
     *
     * @param record 审计记录，不能为空
     * @return JSON 对象节点
     */
    public ObjectNode auditRecordNode(AdminAuditRecord record) {
        ObjectNode node = mapper.createObjectNode();
        node.put("sequence", record.sequence());
        node.put("timestampMs", record.timestampMs());
        node.put("requestId", record.requestId());
        node.put("principalId", record.principalId());
        node.put("role", record.role());
        node.put("action", record.action());
        node.put("httpMethod", record.httpMethod());
        node.put("path", record.path());
        node.put("target", record.target());
        node.put("reason", record.reason());
        node.put("confirm", record.confirm());
        node.put("outcome", record.outcome().name());
        node.put("errorCode", record.errorCode());
        node.put("message", record.message());
        node.put("durationMs", record.durationMs());
        return node;
    }

    /**
     * 投影 CP 写结果：包含 operation、cpRev、resourceVersion、replayed 与业务载荷。
     *
     * @param operation 已执行的 CP 操作名
     * @param result    CP 写结果，不能为空
     * @return JSON 对象节点
     */
    public ObjectNode cpWriteResultNode(String operation, CpAdminWriteResult result) {
        ObjectNode node = mapper.createObjectNode();
        node.put("operation", operation);
        node.put("cpRev", result.cpRev());
        node.put("resourceVersion", result.resourceVersion());
        node.put("replayed", result.replayed());
        JsonNode payload = payloadNode(result.payload());
        if (payload != null) {
            node.set("payload", payload);
        }
        return node;
    }

    /**
     * 投影 CP 读结果：包含 cpRev、servedConsistency 与业务载荷。
     *
     * @param result CP 读结果，不能为空
     * @return JSON 对象节点
     */
    public ObjectNode cpReadResultNode(CpAdminReadResult result) {
        ObjectNode node = mapper.createObjectNode();
        node.put("cpRev", result.cpRev());
        node.put("servedConsistency", result.servedConsistency());
        JsonNode payload = payloadNode(result.payload());
        if (payload != null) {
            node.set("payload", payload);
        }
        return node;
    }

    /**
     * 把 CP 端口返回的字节载荷转成 JSON 节点。
     *
     * <p>CP 读/写载荷是确定性二进制编码（如 {@code CpReadPayloadCodec} / {@code CpWritePayloadCodec}），
     * 不是 JSON 文本，任何按文本解码或 JSON 解析都可能破坏字节或泄漏乱码。因此统一以标准 Base64
     * （RFC 4648，无换行）文本投影；调用方按 Base64 解码后使用对应 CP 载荷编解码器解析。</p>
     *
     * <p>空载荷返回 null（响应中省略 payload 字段），避免把“无载荷”与“空字节数组的 Base64（空串）”混淆。</p>
     *
     * @param payload 字节载荷，可为 null/空
     * @return JSON 节点；空载荷返回 null
     */
    private JsonNode payloadNode(byte[] payload) {
        if (payload == null || payload.length == 0) {
            return null;
        }
        return mapper.getNodeFactory().textNode(Base64.getEncoder().encodeToString(payload));
    }
}
