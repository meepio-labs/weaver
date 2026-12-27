package com.meepio.middleware.weaver.server.probe;

/**
 * 探测执行器接口：对单个目标执行一次连通性/可用性探测，永不抛出受检异常。
 *
 * <p>实现约束：</p>
 * <ul>
 *   <li>必须在 {@code timeoutMs} 内结束（连接/读超时），不能无限阻塞；</li>
 *   <li>实现应吞掉网络异常并转换为 {@link ProbeResult#failure(long, String)}，由调度器统一统计；</li>
 *   <li>不得修改任何 AP/CP 状态，探测结果只返回给 {@link ProbeScheduler} 做阈值裁决。</li>
 * </ul>
 *
 * @since 0.1.0
 */
public interface ProbeTransport {
    /**
     * 执行一次探测。
     *
     * @param target    探测目标，不能为空
     * @param timeoutMs 超时时间（毫秒，正数）
     * @return 探测结果，永不为 null
     */
    ProbeResult probe(ProbeTarget target, long timeoutMs);
}
