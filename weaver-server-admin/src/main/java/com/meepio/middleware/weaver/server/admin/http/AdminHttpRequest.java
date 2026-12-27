package com.meepio.middleware.weaver.server.admin.http;

import java.io.UnsupportedEncodingException;
import java.net.URLDecoder;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * 管理 HTTP 请求的不可变视图：把 JDK {@code HttpExchange} 的原始信息解析成路由与处理器易用的结构。
 *
 * <p>解析约定：</p>
 * <ul>
 *   <li>{@code rawPath} 按 {@code /} 切段后逐段做 URL 解码，保留路径段语义（编码的 {@code %2F} 不会被当成新段）；</li>
 *   <li>查询参数按 RFC 表单规则解码（{@code +} 视为空格），重复参数保留第一个值，同时保留完整列表；</li>
 *   <li>请求头键统一小写存储，查询时大小写不敏感；</li>
 *   <li>{@code X-Request-Id} 只接受 {@code [A-Za-z0-9._-]{1,64}}，非法或缺失时由服务端生成 UUID，防止日志注入与超长头。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象；构造完成后所有集合均为只读视图。</p>
 *
 * @since 0.1.0
 */
public final class AdminHttpRequest {
    /** 合法请求标识格式：限制字符集与长度，避免日志注入或超长标识占满审计内存。 */
    private static final Pattern REQUEST_ID_PATTERN = Pattern.compile("[A-Za-z0-9._-]{1,64}");

    /** HTTP 方法（原样保留，路由匹配时使用标准大写）。 */
    private final String method;

    /** 原始请求路径（未解码，用于审计与错误信息）。 */
    private final String rawPath;

    /** 解码后的路径段列表（不含空段）。 */
    private final List<String> segments;

    /** 解码后的查询参数（键 → 值列表）。 */
    private final Map<String, List<String>> queryParams;

    /** 小写键的请求头映射（同名头取第一个值）。 */
    private final Map<String, String> headers;

    /** 请求体字节；空请求体为空数组。 */
    private final byte[] body;

    /** 经过校验或生成的请求标识。 */
    private final String requestId;

    /** 请求开始处理时间（注入时钟毫秒）。 */
    private final long startedAtMs;

    /**
     * 构造不可变请求视图。
     *
     * @param method      HTTP 方法，不能为空
     * @param rawPath     原始路径，可为 null（按空路径处理）
     * @param rawQuery    原始查询串，可为 null
     * @param headers     小写键请求头映射，可为 null
     * @param body        请求体字节，可为 null（按空数组处理）
     * @param requestId   已解析的请求标识，不能为空
     * @param startedAtMs 请求开始时间
     */
    public AdminHttpRequest(String method, String rawPath, String rawQuery, Map<String, String> headers,
                            byte[] body, String requestId, long startedAtMs) {
        if (method == null || method.trim().isEmpty()) {
            throw new IllegalArgumentException("method must not be empty");
        }
        if (requestId == null || requestId.trim().isEmpty()) {
            throw new IllegalArgumentException("requestId must not be empty");
        }
        this.method = method.trim().toUpperCase(Locale.ROOT);
        this.rawPath = rawPath == null ? "/" : rawPath;
        this.segments = parseSegments(this.rawPath);
        this.queryParams = parseQuery(rawQuery);
        this.headers = headers == null
                ? Collections.<String, String>emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<String, String>(headers));
        this.body = body == null ? new byte[0] : body.clone();
        this.requestId = requestId.trim();
        this.startedAtMs = startedAtMs;
    }

    /**
     * 解析或生成请求标识。
     *
     * <p>合法的 {@code X-Request-Id} 原样使用，便于网关/控制台串起链路；缺失或非法时生成 UUID，
     * 保证每条响应与审计记录都拥有可检索的 requestId。</p>
     *
     * @param headerValue 请求头原始值，可为 null
     * @return 合法请求标识或新生成的 UUID
     */
    public static String resolveRequestId(String headerValue) {
        if (headerValue != null) {
            String trimmed = headerValue.trim();
            if (REQUEST_ID_PATTERN.matcher(trimmed).matches()) {
                return trimmed;
            }
        }
        return UUID.randomUUID().toString();
    }

    /**
     * 解析路径段：按 {@code /} 切分，忽略空段，逐段解码。
     *
     * @param rawPath 原始路径
     * @return 不可变路径段列表
     */
    private static List<String> parseSegments(String rawPath) {
        if (rawPath.isEmpty() || "/".equals(rawPath)) {
            return Collections.emptyList();
        }
        String[] parts = rawPath.split("/");
        List<String> parsed = new ArrayList<String>(parts.length);
        for (String part : parts) {
            if (!part.isEmpty()) {
                // 路径段不做表单解码：把 '+' 转义成 %2B，避免被 URLDecoder 误当成空格。
                parsed.add(decode(part.replace("+", "%2B")));
            }
        }
        return Collections.unmodifiableList(parsed);
    }

    /**
     * 解析查询串为多值映射；格式非法（非法百分号转义）抛 {@link IllegalArgumentException}。
     *
     * @param rawQuery 原始查询串，可为 null/空
     * @return 不可变查询参数映射
     */
    private static Map<String, List<String>> parseQuery(String rawQuery) {
        if (rawQuery == null || rawQuery.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, List<String>> mutable = new LinkedHashMap<String, List<String>>();
        String[] pairs = rawQuery.split("&");
        for (String pair : pairs) {
            if (pair.isEmpty()) {
                continue;
            }
            int idx = pair.indexOf('=');
            String rawKey = idx < 0 ? pair : pair.substring(0, idx);
            String rawValue = idx < 0 ? "" : pair.substring(idx + 1);
            String key = decode(rawKey);
            String value = decode(rawValue);
            List<String> values = mutable.get(key);
            if (values == null) {
                values = new ArrayList<String>(1);
                mutable.put(key, values);
            }
            values.add(value);
        }
        Map<String, List<String>> frozen = new LinkedHashMap<String, List<String>>();
        for (Map.Entry<String, List<String>> entry : mutable.entrySet()) {
            frozen.put(entry.getKey(), Collections.unmodifiableList(entry.getValue()));
        }
        return Collections.unmodifiableMap(frozen);
    }

    /**
     * UTF-8 百分号解码。
     *
     * @param value 原始文本
     * @return 解码后文本
     */
    private static String decode(String value) {
        try {
            return URLDecoder.decode(value, "UTF-8");
        } catch (UnsupportedEncodingException e) {
            // JDK 规范保证 UTF-8 一定存在，此分支只做防御性兜底。
            throw new IllegalStateException("UTF-8 is not supported", e);
        }
    }

    /** @return 大写 HTTP 方法 */
    public String method() {
        return method;
    }

    /** @return 原始路径（未解码） */
    public String path() {
        return rawPath;
    }

    /** @return 解码后的路径段（不可变） */
    public List<String> segments() {
        return segments;
    }

    /**
     * 获取查询参数第一个值。
     *
     * @param name 参数名
     * @return 第一个值；不存在返回 null
     */
    public String query(String name) {
        if (name == null) {
            return null;
        }
        List<String> values = queryParams.get(name);
        return values == null || values.isEmpty() ? null : values.get(0);
    }

    /**
     * 获取查询参数所有值。
     *
     * @param name 参数名
     * @return 不可变值列表；不存在返回空列表
     */
    public List<String> queryValues(String name) {
        if (name == null) {
            return Collections.emptyList();
        }
        List<String> values = queryParams.get(name);
        return values == null ? Collections.<String>emptyList() : values;
    }

    /**
     * 获取请求头（大小写不敏感）。
     *
     * @param name 请求头名
     * @return 第一个头值；不存在返回 null
     */
    public String header(String name) {
        if (name == null) {
            return null;
        }
        return headers.get(name.toLowerCase(Locale.ROOT));
    }

    /** @return Authorization 请求头，可为 null */
    public String authorization() {
        return header("Authorization");
    }

    /** @return 请求体字节副本 */
    public byte[] body() {
        return body.clone();
    }

    /** @return 请求体字节长度 */
    public int bodyLength() {
        return body.length;
    }

    /** @return 请求标识 */
    public String requestId() {
        return requestId;
    }

    /** @return 请求开始时间（注入时钟毫秒） */
    public long startedAtMs() {
        return startedAtMs;
    }
}
