package com.meepio.middleware.weaver.server.probe;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;

/**
 * TCP 连通性探测实现：对目标 {@code host:port} 发起带超时的 TCP 建连，成功即视为健康。
 *
 * <p>适用所有 TCP 类服务（HTTP/gRPC/RPC 等），不依赖目标协议语义；通过连接后立即关闭套接字，
 * 不发送业务数据、不读取响应。延迟测量使用纳秒单调时钟计算耗时，不参与业务时间判定。</p>
 *
 * <p>线程安全：无可变状态，可在探测线程池并发调用。</p>
 *
 * @since 0.1.0
 */
public final class TcpProbeTransport implements ProbeTransport {
    /** 探测最大超时上限（int 毫秒范围）。 */
    private static final int MAX_TIMEOUT_MS = Integer.MAX_VALUE;

    /**
     * 执行 TCP 建连探测。
     *
     * @param target    探测目标，不能为空
     * @param timeoutMs 超时（毫秒）
     * @return 成功/失败结果（失败包含异常摘要）
     */
    @Override
    public ProbeResult probe(ProbeTarget target, long timeoutMs) {
        long startNanos = System.nanoTime();
        Socket socket = new Socket();
        try {
            // 使用 probePort() 支持服务级策略/元数据覆盖探测端口，同时保留实例键中的注册端口。
            socket.connect(new InetSocketAddress(target.host(), target.probePort()), clampTimeout(timeoutMs));
            return ProbeResult.success(elapsedMs(startNanos));
        } catch (IOException e) {
            return ProbeResult.failure(elapsedMs(startNanos), e.getClass().getSimpleName() + ": " + e.getMessage());
        } catch (RuntimeException e) {
            return ProbeResult.failure(elapsedMs(startNanos), e.getClass().getSimpleName() + ": " + e.getMessage());
        } finally {
            try {
                socket.close();
            } catch (IOException ignored) {
                // 关闭失败不影响探测结论。
            }
        }
    }

    /** 将 long 超时收敛到 Socket 可接受的 int 范围。 */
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
