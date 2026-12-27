package com.meepio.middleware.weaver.server.probe;

import java.util.Locale;

/**
 * 默认探测传输选择器：根据实例元数据 {@code probe.type} 在 TCP 与 HTTP(S) 之间路由。
 *
 * <p>选择规则：</p>
 * <ul>
 *   <li>未配置 {@code probe.type} 或值为 {@code tcp} → {@link TcpProbeTransport}；</li>
 *   <li>{@code probe.type=http|https} → {@link HttpProbeTransport}；</li>
 *   <li>{@code probe.type=grpc} → {@link GrpcHealthProbeTransport}（标准 gRPC 健康检查协议）；</li>
 *   <li>其他值 → 返回失败结果并提示不支持的探测类型（避免拼写错误静默退化为 TCP）。</li>
 * </ul>
 *
 * <p>线程安全：无可变状态（两个子传输器均无状态），可并发调用。</p>
 *
 * @since 0.1.0
 */
public final class DefaultProbeTransport implements ProbeTransport {
    /** TCP 建连探测实现。 */
    private final TcpProbeTransport tcp = new TcpProbeTransport();
    /** HTTP 探测实现。 */
    private final HttpProbeTransport http = new HttpProbeTransport("http");
    /** HTTPS 探测实现。 */
    private final HttpProbeTransport https = new HttpProbeTransport("https");
    /** gRPC 健康检查协议探测实现。 */
    private final GrpcHealthProbeTransport grpc = new GrpcHealthProbeTransport();

    /**
     * 按目标元数据选择探测方式并执行。
     *
     * @param target    探测目标，不能为空
     * @param timeoutMs 超时（毫秒）
     * @return 探测结果
     */
    @Override
    public ProbeResult probe(ProbeTarget target, long timeoutMs) {
        String rawType = target.metadata().get(ProbeTarget.METADATA_PROBE_TYPE);
        String type = rawType == null || rawType.trim().isEmpty()
                ? "tcp" : rawType.trim().toLowerCase(Locale.ROOT);
        if ("tcp".equals(type)) {
            return tcp.probe(target, timeoutMs);
        }
        if ("http".equals(type)) {
            return http.probe(target, timeoutMs);
        }
        if ("https".equals(type)) {
            return https.probe(target, timeoutMs);
        }
        if ("grpc".equals(type)) {
            return grpc.probe(target, timeoutMs);
        }
        return ProbeResult.failure(0L, "unsupported probe.type: " + rawType);
    }
}
