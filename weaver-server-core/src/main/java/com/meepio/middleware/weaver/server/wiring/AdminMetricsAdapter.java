package com.meepio.middleware.weaver.server.wiring;

import com.meepio.middleware.weaver.observability.metric.Counter;
import com.meepio.middleware.weaver.observability.metric.Gauge;
import com.meepio.middleware.weaver.observability.metric.MetricsRegistry;
import com.meepio.middleware.weaver.server.admin.metrics.MetricView;
import com.meepio.middleware.weaver.server.admin.metrics.MetricsPort;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * 指标快照只读端口适配器：输出进程内已注册计数器快照。
 *
 * <p>当前范围说明：节点级共享 {@link MetricsRegistry} 已接入 CP 侧（状态机/幂等表/Raft 节点）
 * 与主动健康探测调度器指标；AP 推送、SWIM 与同步链路的其余指标仍在后续批次补齐。
 * 尚未注册的指标不会出现在快照中，本适配器<strong>不创建新指标</strong>、不伪造缺失指标值。
 * 外部 Prometheus 导出由独立监控链路负责，管理 HTTP 不承担抓取接口职责。</p>
 *
 * <p>线程安全：无内部可变状态；{@link MetricsRegistry#snapshot()} 返回不可变快照映射。</p>
 *
 * @since 0.1.0
 */
public final class AdminMetricsAdapter implements MetricsPort {
    /** 指标名稳定排序比较器。 */
    private static final Comparator<MetricView> NAME_ORDER = new Comparator<MetricView>() {
        @Override
        public int compare(MetricView left, MetricView right) {
            return left.name().compareTo(right.name());
        }
    };

    /** 节点级指标注册表；null 表示未提供指标来源。 */
    private final MetricsRegistry metrics;
    /** 快照前刷新动作（例如更新 Gauge 采样值）；可为 null。 */
    private final Runnable refreshAction;

    /**
     * 构造指标适配器。
     *
     * @param metrics 节点级指标注册表，可为 null（返回空列表）
     */
    public AdminMetricsAdapter(MetricsRegistry metrics) {
        this(metrics, null);
    }

    /**
     * 构造指标适配器并在每次快照前执行 Gauge 刷新动作。
     *
     * @param metrics       节点级指标注册表，可为 null
     * @param refreshAction 快照前刷新动作（如采样队列深度/成员数等 Gauge），可为 null
     */
    public AdminMetricsAdapter(MetricsRegistry metrics, Runnable refreshAction) {
        this.metrics = metrics;
        this.refreshAction = refreshAction;
    }

    /**
     * 返回当前指标快照，按指标名稳定排序。
     *
     * <p>执行流程：注册表为 null 时直接返回空列表 → 复制注册表快照 → 逐项读取计数器当前值
     * → 按指标名排序 → 返回不可变列表。全程只读，不调用 {@link MetricsRegistry#counter(String)}。</p>
     *
     * @return 按指标名排序的指标列表，永不为 null
     */
    @Override
    public List<MetricView> snapshot() {
        if (metrics == null) {
            return Collections.emptyList();
        }
        if (refreshAction != null) {
            // 采集前刷新 Gauge（队列深度/成员计数/待补拉数量等），只读采样不阻塞组件。
            refreshAction.run();
        }
        Map<String, Counter> currentCounters = metrics.snapshot();
        Map<String, Gauge> currentGauges = metrics.gaugeSnapshot();
        TreeMap<String, MetricView> merged = new TreeMap<String, MetricView>();
        for (Map.Entry<String, Counter> entry : currentCounters.entrySet()) {
            if (entry.getKey() == null || entry.getKey().trim().isEmpty() || entry.getValue() == null) {
                continue;
            }
            merged.put(entry.getKey(), new MetricView(entry.getKey(), entry.getValue().get(),
                    MetricView.TYPE_COUNTER));
        }
        for (Map.Entry<String, Gauge> entry : currentGauges.entrySet()) {
            if (entry.getKey() == null || entry.getKey().trim().isEmpty() || entry.getValue() == null) {
                continue;
            }
            merged.put(entry.getKey(), new MetricView(entry.getKey(), entry.getValue().get(),
                    MetricView.TYPE_GAUGE));
        }
        List<MetricView> views = new ArrayList<MetricView>(merged.values());
        Collections.sort(views, NAME_ORDER);
        return Collections.unmodifiableList(views);
    }
}
