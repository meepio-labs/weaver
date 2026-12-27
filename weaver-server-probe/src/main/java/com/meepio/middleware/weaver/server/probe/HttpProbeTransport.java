package com.meepio.middleware.weaver.server.probe;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URL;

/**
 * HTTP(S) 探测实现：向目标发送 GET 请求，响应码 2xx/3xx 视为成功。
 *
 * <p>目标协议由 {@link ProbeTarget#METADATA_PROBE_TYPE} 显式指定（{@code http} 或 {@code https}），
 * 请求路径由 {@link ProbeTarget#METADATA_PROBE_PATH} 指定（缺省 {@code /}）。
 * 不跟随重定向（3xx 即成功），不读取/缓存响应体，避免大响应拖慢探测。</p>
 *
 * <p>线程安全：无可变状态，可在探测线程池并发调用。</p>
 *
 * @since 0.1.0
 */
public final class HttpProbeTransport implements ProbeTransport {
    /** 默认探测路径。 */
    private static final String DEFAULT_PATH = "/";
    /** 最大超时上限（int 毫秒范围）。 */
    private static final int MAX_TIMEOUT_MS = Integer.MAX_VALUE;

    /** 探测使用的明文或 TLS 协议（{@code http}/{@code https}）。 */
    private final String scheme;

    /**
     * 构造 HTTP(S) 探测器。
     *
     * @param scheme 协议名，只接受 {@code http} 或 {@code https}（忽略大小写）
     */
    public HttpProbeTransport(String scheme) {
        String normalized = scheme == null ? "" : scheme.trim().toLowerCase(java.util.Locale.ROOT);
        if (!"http".equals(normalized) && !"https".equals(normalized)) {
            throw new IllegalArgumentException("unsupported http probe scheme: " + scheme);
        }
        this.scheme = normalized;
    }

    /**
     * 执行一次 HTTP(S) GET 探测。
     *
     * @param target    探测目标，不能为空
     * @param timeoutMs 连接与读取超时（毫秒）
     * @return 成功（2xx/3xx）或失败结果
     */
    @Override
    public ProbeResult probe(ProbeTarget target, long timeoutMs) {
        long startNanos = System.nanoTime();
        HttpURLConnection connection = null;
        try {
            String host = target.host();
            if (host.indexOf(':') >= 0 && !host.startsWith("[")) {
                // IPv6 字面量在 URL 中必须加方括号。
                host = "[" + host + "]";
            }
            String path = target.metadata().get(ProbeTarget.METADATA_PROBE_PATH);
            if (path == null || path.trim().isEmpty()) {
                path = DEFAULT_PATH;
            } else {
                path = path.trim();
                if (!path.startsWith("/")) {
                    path = "/" + path;
                }
            }
            // 使用 probePort() 支持服务级策略/元数据覆盖探测端口，同时保留实例键中的注册端口。
            URL url = new URL(scheme + "://" + host + ":" + target.probePort() + path);
            connection = (HttpURLConnection) url.openConnection();
            connection.setRequestMethod("GET");
            connection.setInstanceFollowRedirects(false);
            int timeout = clampTimeout(timeoutMs);
            connection.setConnectTimeout(timeout);
            connection.setReadTimeout(timeout);
            connection.setRequestProperty("User-Agent", "weaver-probe/1.0");
            int code = connection.getResponseCode();
            long elapsed = elapsedMs(startNanos);
            if (code >= 200 && code < 400) {
                return ProbeResult.success(elapsed);
            }
            return ProbeResult.failure(elapsed, "http status " + code);
        } catch (IOException e) {
            return ProbeResult.failure(elapsedMs(startNanos), e.getClass().getSimpleName() + ": " + e.getMessage());
        } catch (RuntimeException e) {
            return ProbeResult.failure(elapsedMs(startNanos), e.getClass().getSimpleName() + ": " + e.getMessage());
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }

    /** 将 long 超时收敛到 int 范围。 */
    private static int clampTimeout(long timeoutMs) {
        if (timeoutMs <= 1L) {
            return 1;
        }
        return timeoutMs > MAX_TIMEOUT_MS ? MAX_TIMEOUT_MS : (int) timeoutMs;
    }

    /** 计算纳秒起点到当前的毫秒耗时。 */
    private static long elapsedMs(long startNanos) {
        return Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);
    }
}
