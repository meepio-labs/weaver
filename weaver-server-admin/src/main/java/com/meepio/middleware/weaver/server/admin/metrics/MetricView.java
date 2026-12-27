package com.meepio.middleware.weaver.server.admin.metrics;

/**
 * 单条指标快照（指标名 + 当前值）。
 *
 * <p>管理面当前只输出进程内计数器快照；外部 Prometheus 导出由独立监控链路负责，
 * 管理 HTTP 不承担 Prometheus 抓取接口职责。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class MetricView {
    /** 指标类型名：计数器。 */
    public static final String TYPE_COUNTER = "counter";
    /** 指标类型名：瞬时值。 */
    public static final String TYPE_GAUGE = "gauge";

    /** 指标名。 */
    private final String name;
    /** 当前累计值。 */
    private final long value;
    /** 指标类型（{@code counter}/{@code gauge}），供 Prometheus 曝光 TYPE 使用。 */
    private final String type;

    /**
     * 构造指标快照。
     *
     * @param name  指标名，不能为空
     * @param value 当前值
     */
    public MetricView(String name, long value) {
        this(name, value, TYPE_COUNTER);
    }

    /**
     * 构造带类型的指标快照。
     *
     * @param name  指标名，不能为空
     * @param value 当前值
     * @param type  指标类型（{@code counter}/{@code gauge}），不能为空
     */
    public MetricView(String name, long value, String type) {
        if (name == null || name.trim().isEmpty()) {
            throw new IllegalArgumentException("metric name must not be empty");
        }
        if (type == null || type.trim().isEmpty()) {
            throw new IllegalArgumentException("metric type must not be empty");
        }
        this.name = name;
        this.value = value;
        this.type = type.trim().toLowerCase(java.util.Locale.ROOT);
    }

    /** @return 指标名 */
    public String name() { return name; }
    /** @return 当前值 */
    public long value() { return value; }

    /** @return 指标类型（counter/gauge） */
    public String type() { return type; }
}
