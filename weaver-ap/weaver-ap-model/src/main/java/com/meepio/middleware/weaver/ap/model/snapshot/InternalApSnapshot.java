package com.meepio.middleware.weaver.ap.model.snapshot;

import com.meepio.middleware.weaver.ap.model.anchor.SourceAnchor;
import com.meepio.middleware.weaver.ap.model.health.HealthKey;
import com.meepio.middleware.weaver.ap.model.health.HealthRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.foundation.collection.PersistentMap;

/**
 * 内部 AP 成员视图快照（集群节点间同步语义）：
 * 拥有 anchors、墓碑（内含于 records 删除记录）、健康 overlay 与内部元数据。
 * <p>
 * 强制边界：
 * <ul>
 *   <li>捕获必须是 O(1)：只持有 {@link PersistentMap} 不可变快照引用，分片线程禁止拷贝全量实例表；</li>
 *   <li>永不直接下发给 SDK 客户端，也禁止复用为 {@code ClientServiceSnapshot}，
 *       避免 anchor、epoch、墓碑等内部字段泄漏到业务侧。</li>
 * </ul>
 */
public final class InternalApSnapshot {
    /** 该快照所属的服务键（本服务内的视图切片）。 */
    private final ServiceKey serviceKey;
    /** 快照生成时刻该服务的 AP 本地版本，配合 cpRev 组成二元组版本。 */
    private final long apRev;
    /** 实例账本（含墓碑记录）的持久化不可变视图。 */
    private final PersistentMap<InstanceKey, InstanceRecord> records;
    /** 健康 overlay 的持久化不可变视图，key 为 (实例, 探测节点)。 */
    private final PersistentMap<HealthKey, HealthRecord> health;
    /** 各源节点的同步锚点，sourceNodeId → anchor。 */
    private final PersistentMap<String, SourceAnchor> anchors;
    /** 快照捕获时刻的毫秒时间戳，仅用于诊断与预算统计。 */
    private final long capturedAtMs;

    /** 直接用各不可变视图构造快照（不会做任何拷贝）。 */
    public InternalApSnapshot(ServiceKey serviceKey, long apRev,
                              PersistentMap<InstanceKey, InstanceRecord> records,
                              PersistentMap<HealthKey, HealthRecord> health,
                              PersistentMap<String, SourceAnchor> anchors,
                              long capturedAtMs) {
        this.serviceKey = serviceKey;
        this.apRev = apRev;
        this.records = records;
        this.health = health;
        this.anchors = anchors;
        this.capturedAtMs = capturedAtMs;
    }

    /** 返回快照所属服务键。 */
    public ServiceKey serviceKey() {
        return serviceKey;
    }

    /** 返回快照对应的服务级 AP 版本。 */
    public long apRev() {
        return apRev;
    }

    /** 返回实例账本（含墓碑）不可变视图。 */
    public PersistentMap<InstanceKey, InstanceRecord> records() {
        return records;
    }

    /** 返回健康 overlay 不可变视图。 */
    public PersistentMap<HealthKey, HealthRecord> health() {
        return health;
    }

    /** 返回各源同步锚点不可变视图。 */
    public PersistentMap<String, SourceAnchor> anchors() {
        return anchors;
    }

    /** 返回快照捕获时刻时间戳。 */
    public long capturedAtMs() {
        return capturedAtMs;
    }
}
