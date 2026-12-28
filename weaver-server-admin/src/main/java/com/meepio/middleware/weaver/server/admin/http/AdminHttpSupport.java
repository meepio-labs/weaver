package com.meepio.middleware.weaver.server.admin.http;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.server.admin.config.AdminServerConfig;
import com.meepio.middleware.weaver.server.admin.metrics.MetricView;
import com.meepio.middleware.weaver.server.admin.query.PageRequest;

import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 管理 HTTP 分发器与各路由处理器共用的参数解析、响应构造与文本工具（包内可见）。
 *
 * <p>集中维护字段长度上限、分页/布尔/端口解析、错误消息归一化、Prometheus 文本渲染与
 * CP 写载荷审计目标提取，避免各 Handler 与 Dispatcher 之间重复实现或口径漂移。</p>
 *
 * <p>线程安全：无状态工具类。</p>
 *
 * @since 0.1.0
 */
final class AdminHttpSupport {
    /** CP 操作名最大长度。 */
    static final int MAX_OPERATION_LENGTH = 64;
    /** 操作原因最大长度。 */
    static final int MAX_REASON_LENGTH = 512;
    /** 幂等键最大长度。 */
    static final int MAX_IDEMPOTENCY_KEY_LENGTH = 256;
    /** 请求摘要最大长度。 */
    static final int MAX_REQUEST_HASH_LENGTH = 256;
    /** 命名空间/服务名/集群等名称字段最大长度。 */
    static final int MAX_NAME_LENGTH = 200;
    /** CP 查询表达式最大长度。 */
    static final int MAX_CP_QUERY_LENGTH = 4096;

    /** 工具类禁止实例化。 */
    private AdminHttpSupport() {
    }

    /**
     * 构造能力未启用响应（HTTP 501）。
     *
     * @param request    请求
     * @param capability 能力名（仅用于提示，不暴露内部实现）
     * @return UNSUPPORTED 响应
     */
    static AdminHttpResponse unsupported(AdminHttpRequest request, String capability) {
        return AdminHttpResponse.error(request.requestId(), ErrorCode.UNSUPPORTED,
                "capability not enabled: " + capability);
    }

    /**
     * 解析分页查询参数（page / pageSize），非法整数立即失败而不是静默忽略。
     *
     * @param request 请求
     * @param config  管理面配置（提供默认页大小与单页上限）
     * @return 归一化分页参数
     */
    static PageRequest parsePage(AdminHttpRequest request, AdminServerConfig config) {
        Integer page = parseOptionalInt(request.query("page"), "page");
        Integer pageSize = parseOptionalInt(request.query("pageSize"), "pageSize");
        return PageRequest.of(page, pageSize, config.defaultPageSize(), config.maxPageSize());
    }

    /**
     * 解析可空整数查询参数。
     *
     * @param raw  原始值，可为 null/空
     * @param name 参数名（用于错误消息）
     * @return 整数值；缺失返回 null
     * @throws IllegalArgumentException 非整数时
     */
    static Integer parseOptionalInt(String raw, String name) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        try {
            return Integer.valueOf(trimmed);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be an integer");
        }
    }

    /**
     * 解析可空布尔查询参数（仅接受 true/false，大小写不敏感）。
     *
     * @param raw  原始值，可为 null/空
     * @param name 参数名
     * @return 布尔值；缺失返回 false
     * @throws IllegalArgumentException 非 true/false 时
     */
    static boolean parseOptionalBoolean(String raw, String name) {
        if (raw == null || raw.trim().isEmpty()) {
            return false;
        }
        String normalized = raw.trim().toLowerCase(Locale.ROOT);
        if ("true".equals(normalized)) {
            return true;
        }
        if ("false".equals(normalized)) {
            return false;
        }
        throw new IllegalArgumentException(name + " must be true or false");
    }

    /**
     * 解析端口号路径段，并校验合法范围（1..65535）。
     *
     * @param raw 原始段
     * @return 合法端口号
     * @throws IllegalArgumentException 非整数或越界时
     */
    static int parsePort(String raw) {
        int port;
        try {
            port = Integer.parseInt(raw);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("port must be an integer");
        }
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("port out of range: " + raw);
        }
        return port;
    }

    /**
     * 计算限流重试等待毫秒数：至少 1 毫秒，按速率向上取整到「可以补充一个令牌」的时间。
     *
     * @param ratePerSecond 每秒令牌速率（正数）
     * @return 建议重试等待毫秒数
     */
    static long retryAfterMs(long ratePerSecond) {
        long perTokenMs = (1000L + ratePerSecond - 1L) / ratePerSecond;
        return Math.max(1L, perTokenMs);
    }

    /**
     * 归一化参数异常消息，避免返回空 message。
     *
     * @param e 参数异常
     * @return 可读消息
     */
    static String messageOf(IllegalArgumentException e) {
        String message = e.getMessage();
        return message == null || message.trim().isEmpty() ? "invalid argument" : message;
    }

    /**
     * 归一化领域异常消息，避免返回空 message。
     *
     * @param e 携带权威错误信息的领域异常
     * @return 可读消息（空白时返回错误码枚举名，由响应构造器再兜底）
     */
    static String messageOf(RegistryException e) {
        String message = e.error().message();
        return message == null || message.trim().isEmpty() ? e.code().name() : message;
    }

    /**
     * 从 CP 写载荷中尽力提取审计目标（服务键或命名空间）。
     *
     * <p>只用于审计可读性，不参与任何业务判断；不信任载荷中的任何身份字段。</p>
     *
     * @param payload CP 写载荷，可为 null/空
     * @return 审计目标描述；无法提取时返回空串
     */
    static String extractTarget(Map<String, Object> payload) {
        if (payload == null || payload.isEmpty()) {
            return "";
        }
        Object service = payload.get("service");
        if (service instanceof String) {
            return ((String) service).trim();
        }
        Map<?, ?> source = payload;
        if (service instanceof Map) {
            source = (Map<?, ?>) service;
        }
        String namespace = textValue(source.get("namespace"));
        String serviceName = textValue(source.get("serviceName"));
        String group = textValue(source.get("group"));
        if (!namespace.isEmpty() && !serviceName.isEmpty() && !group.isEmpty()) {
            // 服务三元组口径：namespace/group/serviceName，与 ServiceId.path() 保持一致。
            return namespace + "/" + group + "/" + serviceName;
        }
        if (!namespace.isEmpty() && !serviceName.isEmpty()) {
            return namespace + "/" + serviceName;
        }
        if (!namespace.isEmpty()) {
            return namespace;
        }
        return "";
    }

    /**
     * 把载荷值转成去空白文本（null 返回空串）。
     *
     * @param value 原始值
     * @return 文本表示
     */
    static String textValue(Object value) {
        return value == null ? "" : String.valueOf(value).trim();
    }

    /**
     * 把指标列表渲染为 Prometheus 文本曝光格式。
     *
     * @param metrics 指标快照，不能为空
     * @return Prometheus 文本
     */
    static String prometheusText(List<MetricView> metrics) {
        StringBuilder builder = new StringBuilder();
        for (MetricView metric : metrics) {
            if (metric == null || metric.name() == null) {
                continue;
            }
            String name = sanitizePrometheusName(metric.name());
            if (name.isEmpty()) {
                continue;
            }
            builder.append("# HELP ").append(name).append(" Weaver metric ").append(name).append('\n');
            builder.append("# TYPE ").append(name).append(' ').append(metric.type()).append('\n');
            builder.append(name).append(' ').append(metric.value()).append('\n');
        }
        return builder.toString();
    }

    /**
     * 将指标名清洗为合法 Prometheus 指标名（{@code [a-zA-Z_:][a-zA-Z0-9_:]*}）。
     *
     * @param raw 原始指标名
     * @return 清洗后的合法指标名
     */
    static String sanitizePrometheusName(String raw) {
        StringBuilder builder = new StringBuilder(raw.length());
        for (int i = 0; i < raw.length(); i++) {
            char ch = raw.charAt(i);
            boolean valid = (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_' || ch == ':'
                    || (i > 0 && ch >= '0' && ch <= '9');
            builder.append(valid ? ch : '_');
        }
        if (builder.length() > 0 && !(Character.isLetter(builder.charAt(0)) || builder.charAt(0) == '_'
                || builder.charAt(0) == ':')) {
            builder.insert(0, '_');
        }
        return builder.toString();
    }
}
