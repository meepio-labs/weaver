package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.command.payload.AclEntryWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.CpWritePayload;
import com.meepio.middleware.weaver.cp.model.command.payload.NamespaceWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceDelete;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.ProbePolicyWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.QuotaPolicyWrite;
import com.meepio.middleware.weaver.cp.model.command.payload.ServicePolicyWrite;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServiceProbePolicy;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * CP 管理写载荷映射器：把管理 HTTP 层解析出的通用 JSON Map 映射为强类型 CP 写载荷。
 *
 * <p>定位：管理模块（{@code weaver-server-admin}）不依赖 CP 模型，只传递「操作名 + 通用 Map」；
 * 组合根（{@code weaver-server}）在本类完成严格字段映射与类型校验，再把结果交给
 * {@code CpWritePayloadCodec} 做确定性二进制编码。这样既保持模块依赖单向，又避免在 HTTP 层
 * 复制 CP 载荷校验规则。</p>
 *
 * <p>严格校验约定（任何不满足都抛 {@code RegistryException(INVALID_ARGUMENT)}）：</p>
 * <ul>
 *   <li><b>拒绝未知字段</b>：每个操作只接受白名单字段，防止拼写错误被静默忽略；</li>
 *   <li><b>严格 JSON 类型</b>：字符串不接受数字、整数不接受小数/字符串、布尔不接受字符串；</li>
 *   <li><b>必填字段缺失或显式 null 一律拒绝</b>，可选字段仅在字段不存在时使用默认值；</li>
 *   <li><b>标识/文本字段统一去除首尾空白</b>，必填文本去除后为空同样拒绝；</li>
 *   <li><b>metadata / attributes 只接受扁平的字符串到字符串对象</b>，拒绝嵌套对象、数组、null 值；</li>
 *   <li>底层模型构造抛出的 {@link IllegalArgumentException} 统一转换为 {@code INVALID_ARGUMENT}。</li>
 * </ul>
 *
 * <p>线程安全：无状态工具类。</p>
 *
 * @since 0.1.0
 */
final class CpAdminPayloadMapper {

    /** 工具类禁止实例化。 */
    private CpAdminPayloadMapper() {
    }

    /**
     * 把管理请求中的通用载荷映射为对应操作类型的强类型载荷。
     *
     * @param operation CP 操作类型，不能为空
     * @param payload   JSON 对象解析后的通用载荷，可为 null（按空对象处理）
     * @return 强类型 CP 写载荷，永不为 null
     * @throws RegistryException 参数非法（{@code INVALID_ARGUMENT}）时
     */
    static CpWritePayload map(CpOperation operation, Map<String, Object> payload) {
        if (operation == null) {
            throw invalid("operation must not be null");
        }
        // 防御性归一化：端口模型已把 null 归一化为空 Map，这里仍保留兜底，避免直接调用时 NPE。
        Map<String, Object> fields = payload == null
                ? Collections.<String, Object>emptyMap()
                : payload;
        try {
            switch (operation) {
                case PUT_NAMESPACE:
                    return mapNamespaceWrite(fields);
                case PUT_PERSISTENT_INSTANCE:
                    return mapPersistentInstanceWrite(fields);
                case DELETE_PERSISTENT_INSTANCE:
                    return mapPersistentInstanceDelete(fields);
                case PUT_SERVICE_POLICY:
                    return mapServicePolicyWrite(fields);
                case PUT_ACL_ENTRY:
                    return mapAclEntryWrite(fields);
                case PUT_QUOTA_POLICY:
                    return mapQuotaPolicyWrite(fields);
                case PUT_PROBE_POLICY:
                    return mapProbePolicyWrite(fields);
                default:
                    // 新增 CpOperation 但未补映射时显式拒绝，避免落入静默缺省分支。
                    throw invalid("unsupported CP operation: " + operation);
            }
        } catch (IllegalArgumentException e) {
            // 底层模型的二次校验（如权重非负、端口范围）统一转换为权威参数错误。
            throw invalid("invalid CP payload for " + operation + ": " + e.getMessage());
        }
    }

    /**
     * 映射 {@code PUT_NAMESPACE} 载荷。
     *
     * <p>字段：{@code namespace}（必填）、{@code description}（默认空串）、{@code enabled}（默认 true）。</p>
     *
     * @param fields 通用 JSON 字段
     * @return 命名空间写载荷
     */
    private static NamespaceWrite mapNamespaceWrite(Map<String, Object> fields) {
        requireOnlyFields(fields, "PUT_NAMESPACE", "namespace", "description", "enabled");
        String namespace = requiredText(fields, "namespace");
        String description = optionalText(fields, "description", "");
        boolean enabled = optionalBoolean(fields, "enabled", true);
        return NamespaceWrite.of(namespace, description, enabled);
    }

    /**
     * 映射 {@code PUT_PERSISTENT_INSTANCE} 载荷。
     *
     * <p>必填：{@code namespace}、{@code serviceName}、{@code host}、{@code port}、{@code instanceId}；
     * 必填：{@code group}、{@code cluster}；可选：{@code enabled}（默认 true）、{@code weight}（默认 100）、
     * {@code metadata}（默认空对象）、{@code protocol}/{@code zone}/{@code region}/{@code version}（默认空串）。</p>
     *
     * @param fields 通用 JSON 字段
     * @return 持久实例写载荷
     */
    private static PersistentInstanceWrite mapPersistentInstanceWrite(Map<String, Object> fields) {
        requireOnlyFields(fields, "PUT_PERSISTENT_INSTANCE",
                "namespace", "serviceName", "group", "cluster", "host", "port", "instanceId", "enabled", "weight",
                "metadata", "protocol", "zone", "region", "version");
        String namespace = requiredText(fields, "namespace");
        String serviceName = requiredText(fields, "serviceName");
        String group = requiredText(fields, "group");
        String cluster = requiredText(fields, "cluster");
        String host = requiredText(fields, "host");
        int port = requiredInt(fields, "port");
        String instanceId = requiredText(fields, "instanceId");
        boolean enabled = optionalBoolean(fields, "enabled", true);
        int weight = optionalInt(fields, "weight", 100);
        Map<String, String> metadata = optionalStringMap(fields, "metadata");
        String protocol = optionalText(fields, "protocol", "");
        String zone = optionalText(fields, "zone", "");
        String region = optionalText(fields, "region", "");
        String version = optionalText(fields, "version", "");
        CpServiceKey serviceKey = CpServiceKey.of(namespace, group, serviceName);
        CpInstanceKey key = CpInstanceKey.of(serviceKey, host, port);
        PersistentInstanceSpec spec = PersistentInstanceSpec.of(instanceId, enabled, weight, metadata,
                protocol, zone, region, version, cluster);
        return PersistentInstanceWrite.of(key, spec);
    }

    /**
     * 映射 {@code DELETE_PERSISTENT_INSTANCE} 载荷。
     *
     * <p>必填：{@code namespace}、{@code serviceName}、{@code group}、{@code host}、{@code port}。</p>
     *
     * @param fields 通用 JSON 字段
     * @return 持久实例删除载荷
     */
    private static PersistentInstanceDelete mapPersistentInstanceDelete(Map<String, Object> fields) {
        requireOnlyFields(fields, "DELETE_PERSISTENT_INSTANCE",
                "namespace", "serviceName", "group", "host", "port");
        String namespace = requiredText(fields, "namespace");
        String serviceName = requiredText(fields, "serviceName");
        String group = requiredText(fields, "group");
        String host = requiredText(fields, "host");
        int port = requiredInt(fields, "port");
        CpServiceKey serviceKey = CpServiceKey.of(namespace, group, serviceName);
        return PersistentInstanceDelete.of(CpInstanceKey.of(serviceKey, host, port));
    }

    /**
     * 映射 {@code PUT_SERVICE_POLICY} 载荷。
     *
     * <p>必填：{@code namespace}、{@code serviceName}、{@code group}、{@code defaultWeight}；
     * 可选：{@code attributes}（默认空对象）。</p>
     *
     * @param fields 通用 JSON 字段
     * @return 服务策略写载荷
     */
    private static ServicePolicyWrite mapServicePolicyWrite(Map<String, Object> fields) {
        requireOnlyFields(fields, "PUT_SERVICE_POLICY",
                "namespace", "serviceName", "group", "defaultWeight", "attributes");
        String namespace = requiredText(fields, "namespace");
        String serviceName = requiredText(fields, "serviceName");
        String group = requiredText(fields, "group");
        int defaultWeight = requiredInt(fields, "defaultWeight");
        Map<String, String> attributes = optionalStringMap(fields, "attributes");
        return ServicePolicyWrite.of(CpServiceKey.of(namespace, group, serviceName),
                defaultWeight, attributes);
    }

    /**
     * 映射 {@code PUT_ACL_ENTRY} 载荷。
     *
     * <p>必填：{@code entryId}、{@code principal}、{@code action}、{@code allow}；
     * 可选：{@code namespace}/{@code serviceName}（默认 {@code *}，显式传入时不能为空）。</p>
     *
     * @param fields 通用 JSON 字段
     * @return ACL 条目写载荷
     */
    private static AclEntryWrite mapAclEntryWrite(Map<String, Object> fields) {
        requireOnlyFields(fields, "PUT_ACL_ENTRY",
                "entryId", "principal", "namespace", "serviceName", "action", "allow");
        String entryId = requiredText(fields, "entryId");
        String principal = requiredText(fields, "principal");
        String namespace = optionalNonEmptyText(fields, "namespace", "*");
        String serviceName = optionalNonEmptyText(fields, "serviceName", "*");
        String action = requiredText(fields, "action");
        boolean allow = requiredBoolean(fields, "allow");
        return AclEntryWrite.of(AclEntry.of(entryId, principal, namespace, serviceName, action, allow));
    }

    /**
     * 映射 {@code PUT_QUOTA_POLICY} 载荷。
     *
     * <p>必填：{@code namespace}、{@code maxInstances}、{@code maxServices}（负数表示不限制）；
     * 可选：{@code serviceName}（默认 {@code *}，显式传入时不能为空）。</p>
     *
     * @param fields 通用 JSON 字段
     * @return 配额策略写载荷
     */
    private static QuotaPolicyWrite mapQuotaPolicyWrite(Map<String, Object> fields) {
        requireOnlyFields(fields, "PUT_QUOTA_POLICY",
                "namespace", "serviceName", "maxInstances", "maxServices");
        String namespace = requiredText(fields, "namespace");
        String serviceName = optionalNonEmptyText(fields, "serviceName", "*");
        int maxInstances = requiredInt(fields, "maxInstances");
        int maxServices = requiredInt(fields, "maxServices");
        return QuotaPolicyWrite.of(QuotaPolicy.of(namespace, serviceName, maxInstances, maxServices));
    }

    /**
     * 映射 {@code PUT_PROBE_POLICY} 载荷。
     *
     * <p>必填：{@code namespace}、{@code serviceName}、{@code group}；可选：
     * {@code enabled}（默认 true）、{@code probeType}（默认 {@code tcp}）、{@code path}（默认 {@code /}）、
     * {@code port}（默认 0 表示使用实例端口）、{@code grpcService}（默认空串）、
     * {@code intervalMs}（默认 5000）、{@code timeoutMs}（默认 1000）、
     * {@code failureThreshold}（默认 3）、{@code successThreshold}（默认 2）。</p>
     *
     * <p>映射时先用 {@link ServiceProbePolicy} 做一次预校验与归一化（如探测类型转小写、路径补前导斜杠），
     * 使相同语义的输入得到完全一致的规范载荷与幂等摘要。</p>
     *
     * @param fields 通用 JSON 字段
     * @return 探测策略写载荷
     */
    private static ProbePolicyWrite mapProbePolicyWrite(Map<String, Object> fields) {
        requireOnlyFields(fields, "PUT_PROBE_POLICY",
                "namespace", "serviceName", "group", "enabled", "probeType", "path", "port",
                "grpcService", "intervalMs", "timeoutMs", "failureThreshold", "successThreshold");
        String namespace = requiredText(fields, "namespace");
        String serviceName = requiredText(fields, "serviceName");
        String group = requiredText(fields, "group");
        boolean enabled = optionalBoolean(fields, "enabled", true);
        String probeType = optionalText(fields, "probeType", ServiceProbePolicy.DEFAULT_PROBE_TYPE);
        String path = optionalText(fields, "path", ServiceProbePolicy.DEFAULT_PATH);
        int port = optionalInt(fields, "port", ServiceProbePolicy.DEFAULT_PORT);
        String grpcService = optionalText(fields, "grpcService", ServiceProbePolicy.DEFAULT_GRPC_SERVICE);
        long intervalMs = optionalLong(fields, "intervalMs", ServiceProbePolicy.DEFAULT_INTERVAL_MS);
        long timeoutMs = optionalLong(fields, "timeoutMs", ServiceProbePolicy.DEFAULT_TIMEOUT_MS);
        int failureThreshold = optionalInt(fields, "failureThreshold",
                ServiceProbePolicy.DEFAULT_FAILURE_THRESHOLD);
        int successThreshold = optionalInt(fields, "successThreshold",
                ServiceProbePolicy.DEFAULT_SUCCESS_THRESHOLD);
        CpServiceKey serviceKey = CpServiceKey.of(namespace, group, serviceName);
        // 预构造权威策略对象：复用其字段校验与归一化规则，非法参数在上报负载前即被拒绝。
        ServiceProbePolicy normalized = ServiceProbePolicy.of(serviceKey, enabled, probeType, path, port,
                grpcService, intervalMs, timeoutMs, failureThreshold, successThreshold, 0L);
        return ProbePolicyWrite.of(serviceKey, normalized.enabled(), normalized.probeType(), normalized.path(),
                normalized.port(), normalized.grpcService(), normalized.intervalMs(), normalized.timeoutMs(),
                normalized.failureThreshold(), normalized.successThreshold());
    }

    // ------------------------------------------------------------------
    // 字段校验与类型解析
    // ------------------------------------------------------------------

    /**
     * 校验载荷只包含白名单字段，拒绝未知字段。
     *
     * @param fields    通用 JSON 字段
     * @param operation 操作名（用于错误信息）
     * @param allowed   允许的字段名集合
     * @throws RegistryException 存在未知字段时
     */
    private static void requireOnlyFields(Map<String, Object> fields, String operation, String... allowed) {
        Set<String> allowedSet = new HashSet<String>(Arrays.asList(allowed));
        for (String key : fields.keySet()) {
            if (key == null || !allowedSet.contains(key)) {
                throw invalid("unknown field '" + key + "' for operation " + operation);
            }
        }
    }

    /**
     * 读取必填文本：缺失、null、非字符串或去空白后为空都拒绝。
     *
     * @param fields 通用 JSON 字段
     * @param field  字段名
     * @return 去空白后的非空文本
     */
    private static String requiredText(Map<String, Object> fields, String field) {
        if (!fields.containsKey(field) || fields.get(field) == null) {
            throw invalid(field + " is required");
        }
        return parseText(fields.get(field), field, false);
    }

    /**
     * 读取可选文本：字段不存在返回默认值；存在时必须是字符串且允许为空串。
     *
     * @param fields       通用 JSON 字段
     * @param field        字段名
     * @param defaultValue 字段缺失时的默认值
     * @return 去空白后的文本或默认值
     */
    private static String optionalText(Map<String, Object> fields, String field, String defaultValue) {
        if (!fields.containsKey(field)) {
            return defaultValue;
        }
        return parseText(fields.get(field), field, true);
    }

    /**
     * 读取可选非空文本：字段不存在返回默认值；存在时必须非空（用于通配符字段默认 {@code *}）。
     *
     * @param fields       通用 JSON 字段
     * @param field        字段名
     * @param defaultValue 字段缺失时的默认值
     * @return 去空白后的非空文本或默认值
     */
    private static String optionalNonEmptyText(Map<String, Object> fields, String field, String defaultValue) {
        if (!fields.containsKey(field)) {
            return defaultValue;
        }
        return parseText(fields.get(field), field, false);
    }

    /**
     * 解析字符串字段，拒绝 null 与非字符串类型，并统一去除首尾空白。
     *
     * @param value      原始值
     * @param field      字段名
     * @param allowEmpty 是否允许空串
     * @return 去空白后的文本
     */
    private static String parseText(Object value, String field, boolean allowEmpty) {
        if (value == null) {
            throw invalid(field + " must not be null");
        }
        if (!(value instanceof String)) {
            throw invalid(field + " must be a string");
        }
        String text = ((String) value).trim();
        if (!allowEmpty && text.isEmpty()) {
            throw invalid(field + " must not be empty");
        }
        return text;
    }

    /**
     * 读取必填整数：缺失或显式 null 拒绝。
     *
     * @param fields 通用 JSON 字段
     * @param field  字段名
     * @return int 值
     */
    private static int requiredInt(Map<String, Object> fields, String field) {
        if (!fields.containsKey(field) || fields.get(field) == null) {
            throw invalid(field + " is required");
        }
        return parseInt(fields.get(field), field);
    }

    /**
     * 读取可选整数：字段不存在返回默认值，存在时必须是整数。
     *
     * @param fields       通用 JSON 字段
     * @param field        字段名
     * @param defaultValue 字段缺失时的默认值
     * @return int 值或默认值
     */
    private static int optionalInt(Map<String, Object> fields, String field, int defaultValue) {
        if (!fields.containsKey(field)) {
            return defaultValue;
        }
        return parseInt(fields.get(field), field);
    }

    /**
     * 读取可选长整数：字段不存在返回默认值，存在时必须是整数字面量（拒绝小数/字符串/布尔）。
     *
     * @param fields       通用 JSON 字段
     * @param field        字段名
     * @param defaultValue 字段缺失时的默认值
     * @return long 值或默认值
     */
    private static long optionalLong(Map<String, Object> fields, String field, long defaultValue) {
        if (!fields.containsKey(field)) {
            return defaultValue;
        }
        Object value = fields.get(field);
        if (value == null) {
            throw invalid(field + " must not be null");
        }
        if (value instanceof Integer || value instanceof Short || value instanceof Byte || value instanceof Long) {
            return ((Number) value).longValue();
        }
        if (value instanceof BigInteger) {
            throw invalid(field + " is out of long range");
        }
        throw invalid(field + " must be an integer");
    }

    /**
     * 解析整数并校验 int 范围。
     *
     * <p>只接受 Jackson 整数反序列化产生的整型包装类型；小数点数字（如 {@code 1.0}）、
     * 数字字符串（如 {@code "8080"}）、布尔值一律拒绝，避免隐式类型转换导致契约漂移。</p>
     *
     * @param value 原始值
     * @param field 字段名
     * @return int 值
     */
    private static int parseInt(Object value, String field) {
        if (value == null) {
            throw invalid(field + " must not be null");
        }
        long raw;
        if (value instanceof Integer || value instanceof Short || value instanceof Byte) {
            raw = ((Number) value).longValue();
        } else if (value instanceof Long) {
            raw = ((Long) value).longValue();
        } else if (value instanceof BigInteger) {
            throw invalid(field + " is out of int range");
        } else {
            throw invalid(field + " must be an integer");
        }
        if (raw < Integer.MIN_VALUE || raw > Integer.MAX_VALUE) {
            throw invalid(field + " is out of int range");
        }
        return (int) raw;
    }

    /**
     * 读取必填布尔：缺失、null 或非布尔类型拒绝。
     *
     * @param fields 通用 JSON 字段
     * @param field  字段名
     * @return boolean 值
     */
    private static boolean requiredBoolean(Map<String, Object> fields, String field) {
        if (!fields.containsKey(field) || fields.get(field) == null) {
            throw invalid(field + " is required");
        }
        return parseBoolean(fields.get(field), field);
    }

    /**
     * 读取可选布尔：字段不存在返回默认值，存在时必须是布尔类型。
     *
     * @param fields       通用 JSON 字段
     * @param field        字段名
     * @param defaultValue 字段缺失时的默认值
     * @return boolean 值或默认值
     */
    private static boolean optionalBoolean(Map<String, Object> fields, String field, boolean defaultValue) {
        if (!fields.containsKey(field)) {
            return defaultValue;
        }
        return parseBoolean(fields.get(field), field);
    }

    /**
     * 解析布尔字段，拒绝 null、字符串、数字等隐式可转换类型。
     *
     * @param value 原始值
     * @param field 字段名
     * @return boolean 值
     */
    private static boolean parseBoolean(Object value, String field) {
        if (value == null) {
            throw invalid(field + " must not be null");
        }
        if (!(value instanceof Boolean)) {
            throw invalid(field + " must be a boolean");
        }
        return ((Boolean) value).booleanValue();
    }

    /**
     * 读取可选扁平字符串映射（metadata / attributes）。
     *
     * <p>约束：字段缺失返回空 Map（不可变）；存在时必须是 JSON 对象，键去空白后不能为空且不能重复，
     * 值必须是字符串（显式 null、数字、嵌套对象/数组均拒绝）。</p>
     *
     * @param fields 通用 JSON 字段
     * @param field  字段名
     * @return 不可变的字符串到字符串映射
     */
    private static Map<String, String> optionalStringMap(Map<String, Object> fields, String field) {
        if (!fields.containsKey(field)) {
            return Collections.emptyMap();
        }
        Object raw = fields.get(field);
        if (raw == null) {
            throw invalid(field + " must not be null");
        }
        if (!(raw instanceof Map)) {
            throw invalid(field + " must be a JSON object");
        }
        Map<String, String> result = new LinkedHashMap<String, String>();
        for (Map.Entry<?, ?> entry : ((Map<?, ?>) raw).entrySet()) {
            if (!(entry.getKey() instanceof String)) {
                throw invalid(field + " keys must be strings");
            }
            String key = ((String) entry.getKey()).trim();
            if (key.isEmpty()) {
                throw invalid(field + " keys must not be empty");
            }
            if (result.containsKey(key)) {
                throw invalid(field + " contains duplicate key after trimming: " + key);
            }
            Object value = entry.getValue();
            if (!(value instanceof String)) {
                throw invalid(field + "." + key + " must be a string");
            }
            result.put(key, (String) value);
        }
        return Collections.unmodifiableMap(result);
    }

    /**
     * 构造权威参数错误异常。
     *
     * @param message 错误描述
     * @return 带 {@code INVALID_ARGUMENT} 的异常
     */
    private static RegistryException invalid(String message) {
        return new RegistryException(ErrorCode.INVALID_ARGUMENT, message);
    }
}
