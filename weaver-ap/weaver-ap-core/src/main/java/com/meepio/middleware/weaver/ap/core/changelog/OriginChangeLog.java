package com.meepio.middleware.weaver.ap.core.changelog;

import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.common.config.RegistryConfig;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.TreeMap;

/**
 * 单个 {@code (sourceNodeId, epoch, serviceKey)} 维度的源变更日志。
 * <p>
 * 保留策略采用三重阈值，任意一个先到即触发从最旧事件开始截断：
 * <ol>
 *   <li>时间窗口：事件 HLC 物理时间早于 {@code now - retentionMs}；</li>
 *   <li>字节上限（主阈值）：累计估算字节超过 {@code maxBytes}；</li>
 *   <li>条数上限（辅阈值）：事件条数超过 {@code maxEntries}。</li>
 * </ol>
 * 截断时同步推进 {@code prunedThroughSeq} 水位，接收端据此清理本地墓碑；
 * 墓碑本身不维护独立 TTL，而是跟随日志截断由所属状态清理，避免分区恢复后旧数据复活。
 * <p>
 * 追加事件强制 seq 严格连续（{@code latestSeq + 1}），若出现跳号说明源状态机分配有误，
 * 直接抛 {@link IllegalStateException} 快速失败。
 */
public final class OriginChangeLog {
    /** 源节点 ID（不可变）。 */
    private final String sourceNodeId;
    /** 日志所属的源 epoch（不可变）。 */
    private final long epoch;
    /** 日志所属的服务键（不可变）。 */
    private final ServiceKey serviceKey;
    /** 时间窗口阈值（毫秒），来自配置 logRetentionMs。 */
    private final long retentionMs;
    /** 字节上限阈值，来自配置 logMaxBytesPerService（主阈值）。 */
    private final long maxBytes;
    /** 条数上限阈值，来自配置 logMaxEntriesPerService（辅阈值）。 */
    private final long maxEntries;
    /** seq → 日志条目，按 seq 有序，支持范围拉取与从最旧截断。 */
    private final NavigableMap<Long, LogEntry> entries = new TreeMap<Long, LogEntry>();
    /** 当前日志累计字节估算值，随 append/prune 同步维护。 */
    private long totalBytes;
    /** 已被截断的最大 seq 水位（只增不减）。 */
    private long prunedThroughSeq;
    /** 已分配的最大 seq；初始为 0 表示尚未产生事件。 */
    private long latestSeq;

    /** 构造日志并读取配置中的三项保留阈值。 */
    public OriginChangeLog(String sourceNodeId, long epoch, ServiceKey serviceKey, RegistryConfig config) {
        this.sourceNodeId = Objects.requireNonNull(sourceNodeId, "sourceNodeId");
        this.epoch = epoch;
        this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        this.retentionMs = config.logRetentionMs();
        this.maxBytes = config.logMaxBytesPerService();
        this.maxEntries = config.logMaxEntriesPerService();
    }

    /** 返回源节点 ID。 */
    public String sourceNodeId() {
        return sourceNodeId;
    }

    /** 返回所属源 epoch。 */
    public long epoch() {
        return epoch;
    }

    /** 返回所属服务键。 */
    public ServiceKey serviceKey() {
        return serviceKey;
    }

    /** 返回已分配的最新 seq。 */
    public long latestSeq() {
        return latestSeq;
    }

    /** 返回当前仍在日志中的最小 seq；日志为空时返回 0。 */
    public long oldestSeq() {
        Map.Entry<Long, LogEntry> first = entries.firstEntry();
        return first == null ? 0L : first.getKey();
    }

    /** 返回已截断水位 prunedThroughSeq。 */
    public long prunedThroughSeq() {
        return prunedThroughSeq;
    }

    /** 返回当前日志条数。 */
    public int size() {
        return entries.size();
    }

    /** 返回当前日志累计估算字节数。 */
    public long totalBytes() {
        return totalBytes;
    }

    /**
     * 追加一条源事件：校验 seq 严格等于 {@code latestSeq + 1}，估算字节计入预算，
     * 更新 latestSeq。注意本方法不自动截断，由上层按周期或阈值触发 {@link #prune(long)}。
     */
    public void append(ChangeEvent event) {
        Objects.requireNonNull(event, "event");
        if (event.seq() != latestSeq + 1L) {
            throw new IllegalStateException("non-sequential origin event: expected " + (latestSeq + 1L)
                    + " but got " + event.seq());
        }
        long bytes = ChangeEventSizer.estimateBytes(event);
        entries.put(event.seq(), new LogEntry(event, bytes));
        totalBytes += bytes;
        latestSeq = event.seq();
    }

    /**
     * 按三重阈值从最旧事件开始截断日志。
     * <p>
     * 循环取最旧条目，直到时间/字节/条数均不超限为止；每移除一条就更新
     * {@code prunedThroughSeq}（取 max 保证只增不减）并扣减字节预算。
     * 时间判断使用事件自身 HLC 物理时间与注入时钟的 {@code nowMs} 比较，不直接读系统时钟。
     *
     * @param nowMs 由注入的 Clock 提供的当前时间（毫秒）
     * @return 本次截断的统计结果（是否截断、前后条数与字节数、最新截断水位）
     */
    public PruneResult prune(long nowMs) {
        long beforeBytes = totalBytes;
        int beforeCount = entries.size();
        boolean trimmed = false;
        long cutoff = nowMs - retentionMs;
        while (!entries.isEmpty()) {
            Map.Entry<Long, LogEntry> oldest = entries.firstEntry();
            boolean overTime = oldest.getValue().event.eventVersion().physicalMs() < cutoff;
            boolean overBytes = totalBytes > maxBytes;
            boolean overCount = entries.size() > maxEntries;
            if (!overTime && !overBytes && !overCount) {
                break;
            }
            trimmed = true;
            entries.pollFirstEntry();
            totalBytes -= oldest.getValue().bytes;
            prunedThroughSeq = Math.max(prunedThroughSeq, oldest.getKey());
        }
        return new PruneResult(trimmed, beforeCount, beforeBytes, entries.size(), totalBytes, prunedThroughSeq);
    }

    /** 判断某个 seq 是否仍在日志中。 */
    public boolean contains(long seq) {
        return entries.containsKey(seq);
    }

    /** 按 seq 读取事件；不存在返回 null。 */
    public ChangeEvent get(long seq) {
        LogEntry entry = entries.get(seq);
        return entry == null ? null : entry.event;
    }

    /**
     * 区间拉取：返回 seq 大于 {@code fromExclusive} 的最多 {@code maxCount} 条事件。
     * <p>
     * 若请求起点已被截断（{@code fromExclusive < prunedThroughSeq}），说明增量窗口已失效，
     * 返回 {@code truncated=true} 且事件列表为空，调用方必须放弃增量、改为拉取服务全量快照对齐。
     * 返回的事件列表不可变，避免调用方误改日志内容。
     */
    public PullResult pull(long fromExclusive, int maxCount) {
        if (maxCount <= 0) {
            throw new IllegalArgumentException("maxCount must be positive");
        }
        boolean truncated = fromExclusive < prunedThroughSeq;
        if (truncated) {
            return new PullResult(Collections.<ChangeEvent>emptyList(), true, oldestSeq(), latestSeq(), prunedThroughSeq);
        }
        List<ChangeEvent> result = new ArrayList<ChangeEvent>();
        for (Map.Entry<Long, LogEntry> entry : entries.tailMap(fromExclusive, false).entrySet()) {
            if (result.size() >= maxCount) {
                break;
            }
            result.add(entry.getValue().event);
        }
        return new PullResult(Collections.unmodifiableList(result), false, oldestSeq(), latestSeq(), prunedThroughSeq);
    }

    /** 日志条目包装：事件本体 + 估算字节数，字节数在 append 时一次算好。 */
    private static final class LogEntry {
        /** 原始不可变事件。 */
        final ChangeEvent event;
        /** 该事件的估算字节数，用于预算扣减。 */
        final long bytes;

        /** 包装构造。 */
        LogEntry(ChangeEvent event, long bytes) {
            this.event = event;
            this.bytes = bytes;
        }
    }

    /** 截断操作的结果统计，便于指标上报与测试断言。 */
    public static final class PruneResult {
        /** 本次是否实际移除了条目。 */
        private final boolean trimmed;
        /** 截断前条数。 */
        private final int beforeCount;
        /** 截断前字节数。 */
        private final long beforeBytes;
        /** 截断后条数。 */
        private final int afterCount;
        /** 截断后字节数。 */
        private final long afterBytes;
        /** 截断后的水位 prunedThroughSeq。 */
        private final long prunedThroughSeq;

        /** 内部构造，由 prune 生成。 */
        PruneResult(boolean trimmed, int beforeCount, long beforeBytes, int afterCount, long afterBytes,
                    long prunedThroughSeq) {
            this.trimmed = trimmed;
            this.beforeCount = beforeCount;
            this.beforeBytes = beforeBytes;
            this.afterCount = afterCount;
            this.afterBytes = afterBytes;
            this.prunedThroughSeq = prunedThroughSeq;
        }

        /** 是否发生截断。 */
        public boolean trimmed() {
            return trimmed;
        }

        /** 截断前条数。 */
        public int beforeCount() {
            return beforeCount;
        }

        /** 截断前字节数。 */
        public long beforeBytes() {
            return beforeBytes;
        }

        /** 截断后条数。 */
        public int afterCount() {
            return afterCount;
        }

        /** 截断后字节数。 */
        public long afterBytes() {
            return afterBytes;
        }

        /** 截断后的水位。 */
        public long prunedThroughSeq() {
            return prunedThroughSeq;
        }
    }

    /** 区间拉取结果：事件列表 + 是否因截断失效 + 当前日志边界与水位。 */
    public static final class PullResult {
        /** 拉取到的有序事件列表（截断时为空列表）。 */
        private final List<ChangeEvent> events;
        /** true 表示请求起点已超出保留窗口，必须改走全量快照。 */
        private final boolean truncated;
        /** 返回时日志中的最小 seq。 */
        private final long oldestSeq;
        /** 返回时日志中的最大 seq。 */
        private final long latestSeq;
        /** 返回时日志的截断水位。 */
        private final long prunedThroughSeq;

        /** 内部构造，由 pull 生成。 */
        PullResult(List<ChangeEvent> events, boolean truncated, long oldestSeq, long latestSeq, long prunedThroughSeq) {
            this.events = events;
            this.truncated = truncated;
            this.oldestSeq = oldestSeq;
            this.latestSeq = latestSeq;
            this.prunedThroughSeq = prunedThroughSeq;
        }

        /** 返回事件列表。 */
        public List<ChangeEvent> events() {
            return events;
        }

        /** 返回是否因截断而无法增量补齐。 */
        public boolean truncated() {
            return truncated;
        }

        /** 返回日志最小 seq。 */
        public long oldestSeq() {
            return oldestSeq;
        }

        /** 返回日志最大 seq。 */
        public long latestSeq() {
            return latestSeq;
        }

        /** 返回日志截断水位。 */
        public long prunedThroughSeq() {
            return prunedThroughSeq;
        }
    }
}
