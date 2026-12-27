package com.meepio.middleware.weaver.server.admin.metrics;

import java.util.List;

/**
 * 指标快照只读端口：由服务端组合根聚合已启用组件的进程内指标注册表。
 *
 * <p>实现约束：只读、线程安全；返回列表必须按指标名稳定排序；不得创建新指标或触发计数器初始化。</p>
 *
 * @since 0.1.0
 */
public interface MetricsPort {
    /**
     * 返回当前指标快照。
     *
     * @return 按指标名排序的指标列表，永不为 null
     */
    List<MetricView> snapshot();
}
