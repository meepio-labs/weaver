package com.meepio.middleware.weaver.observability.metric;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 进程内指标注册表，按指标名管理 {@link Counter}。
 *
 * <p>当前以指标名（含可选标签拼装后的名字）为 key；业务模块通过名称常量获取同一个 Counter 实例，
 * 保证同一指标全局唯一累加。后续接入外部指标系统时应仅在本类做导出适配，不改变业务调用方式。</p>
 *
 * <p>并发：使用 {@link ConcurrentHashMap} + {@code putIfAbsent}，并发首次创建同名指标只会保留一个实例。</p>
 */
public final class MetricsRegistry {
    /** 指标名 -> 计数器；进程生命周期内只增不删。 */
    private final ConcurrentHashMap<String, Counter> counters = new ConcurrentHashMap<String, Counter>();
    /** 指标名 -> 瞬时值；进程生命周期内只增不删。 */
    private final ConcurrentHashMap<String, Gauge> gauges = new ConcurrentHashMap<String, Gauge>();

    /**
     * 获取或创建具名计数器。
     *
     * @param name 指标名，建议使用 {@link MetricNames} 常量
     * @return 对应计数器实例
     *
     * <p>流程：先无锁 get 快路径 -> 未命中创建候选 -> putIfAbsent 处理并发创建竞争 ->
     * 返回 race 中胜出的实例，确保所有调用方持有同一对象。</p>
     */
    public Counter counter(String name) {
        Counter existing = counters.get(name);
        if (existing != null) {
            return existing;
        }
        Counter created = new Counter();
        Counter raced = counters.putIfAbsent(name, created);
        return raced == null ? created : raced;
    }

    /**
     * 将指定计数器加一。
     *
     * @param name 指标名
     */
    public void increment(String name) {
        counter(name).increment();
    }

    /**
     * 查询指标当前值。
     *
     * @param name 指标名
     * @return 指标值；未注册过返回 0（不创建新计数器）
     */
    public long value(String name) {
        Counter counter = counters.get(name);
        return counter == null ? 0L : counter.get();
    }

    /**
     * 返回所有指标的当前快照（名称到 Counter 的不可变映射）。
     *
     * @return 不可变快照映射
     */
    public Map<String, Counter> snapshot() {
        // 复制一份 HashMap 防止遍历期间注册表新增指标导致弱一致视图；外层包装为不可变。
        return Collections.unmodifiableMap(new java.util.HashMap<String, Counter>(counters));
    }

    /**
     * 获取或创建具名瞬时值指标（Gauge）。
     *
     * @param name 指标名
     * @return 对应 Gauge 实例
     */
    public Gauge gauge(String name) {
        Gauge existing = gauges.get(name);
        if (existing != null) {
            return existing;
        }
        Gauge created = new Gauge();
        Gauge raced = gauges.putIfAbsent(name, created);
        return raced == null ? created : raced;
    }

    /**
     * 查询 Gauge 当前值；未注册时返回 0（不创建新 Gauge）。
     *
     * @param name 指标名
     * @return 当前值
     */
    public long gaugeValue(String name) {
        Gauge gauge = gauges.get(name);
        return gauge == null ? 0L : gauge.get();
    }

    /**
     * 返回所有 Gauge 的不可变快照映射。
     *
     * @return 不可变快照映射
     */
    public Map<String, Gauge> gaugeSnapshot() {
        return Collections.unmodifiableMap(new java.util.HashMap<String, Gauge>(gauges));
    }
}
