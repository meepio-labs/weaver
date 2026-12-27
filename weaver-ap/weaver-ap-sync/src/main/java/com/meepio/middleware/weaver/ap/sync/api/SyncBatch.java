package com.meepio.middleware.weaver.ap.sync.api;

import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * 集群内部同步的一批变更事件（领域模型，不依赖 proto 生成类型）。
 * <p>
 * 对应设计文档 §7.3 / §7.5 的 {@code ChangeBatch} 语义：
 * <ul>
 *   <li>同一 source、同一 epoch、同一 serviceKey 下的一段有序事件；</li>
 *   <li>{@code truncated=true} 表示请求起点已被源端日志截断，接收端必须升级快照；</li>
 *   <li>{@code prunedThroughSeq} 是源端墓碑/日志截断水位，接收端据此清理本地墓碑；</li>
 *   <li>{@code oldestSeq/latestSeq} 用于诊断与 Gap 估算。</li>
 * </ul>
 * 不可变值对象，可安全跨线程传递。
 */
public final class SyncBatch {
    /** 源节点 ID。 */
    private final String sourceNodeId;
    /** 源节点 epoch。 */
    private final long epoch;
    /** 事件所属服务键。 */
    private final ServiceKey serviceKey;
    /** 有序事件列表（按 seq 升序）。 */
    private final List<ChangeEvent> events;
    /** 请求起点是否已被源端截断。 */
    private final boolean truncated;
    /** 批次返回时源端日志最小 seq。 */
    private final long oldestSeq;
    /** 批次返回时源端日志最大 seq。 */
    private final long latestSeq;
    /** 源端日志/墓碑截断水位。 */
    private final long prunedThroughSeq;

    /** 构造不可变批次；事件列表做防御性拷贝并包装为不可修改视图。 */
    public SyncBatch(String sourceNodeId, long epoch, ServiceKey serviceKey, List<ChangeEvent> events,
                     boolean truncated, long oldestSeq, long latestSeq, long prunedThroughSeq) {
        if (sourceNodeId == null || sourceNodeId.isEmpty()) {
            throw new IllegalArgumentException("sourceNodeId must not be empty");
        }
        this.sourceNodeId = sourceNodeId;
        this.epoch = epoch;
        this.serviceKey = Objects.requireNonNull(serviceKey, "serviceKey");
        this.events = events == null ? Collections.<ChangeEvent>emptyList()
                : Collections.unmodifiableList(new ArrayList<ChangeEvent>(events));
        this.truncated = truncated;
        this.oldestSeq = oldestSeq;
        this.latestSeq = latestSeq;
        this.prunedThroughSeq = prunedThroughSeq;
    }

    /** @return 源节点 ID */
    public String sourceNodeId() {
        return sourceNodeId;
    }

    /** @return 源节点 epoch */
    public long epoch() {
        return epoch;
    }

    /** @return 服务键 */
    public ServiceKey serviceKey() {
        return serviceKey;
    }

    /** @return 有序事件列表 */
    public List<ChangeEvent> events() {
        return events;
    }

    /** @return 是否因源端截断导致增量不可用 */
    public boolean truncated() {
        return truncated;
    }

    /** @return 源端日志最小 seq（空日志为 0） */
    public long oldestSeq() {
        return oldestSeq;
    }

    /** @return 源端日志最大 seq */
    public long latestSeq() {
        return latestSeq;
    }

    /** @return 源端截断水位 prunedThroughSeq */
    public long prunedThroughSeq() {
        return prunedThroughSeq;
    }
}
