package com.meepio.middleware.weaver.ap.model.change;

import com.meepio.middleware.weaver.ap.model.health.HealthRecord;
import com.meepio.middleware.weaver.ap.model.instance.EventVersion;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import java.util.Objects;

/**
 * 不可变的“源变更日志”事件，是跨节点增量同步与 Gap 补齐的最小传输单元。
 * <p>
 * 一个事件由两部分组成：
 * <ul>
 *   <li>流位置：{@code sourceNodeId + epoch + seq}，接收端据此判定是否重复、是否跳号；</li>
 *   <li>负载：实例记录（REGISTER / DEREGISTER / METADATA_UPDATE）或健康记录（HEALTH_STATUS），
 *       两类负载互斥，由 {@code changeType} 决定哪一侧非空。</li>
 * </ul>
 * 事件一旦生成即不可变，进入持久化或内存日志后按 seq 顺序回放。
 */
public final class ChangeEvent {
    /** 产生该事件的源 Discovery 节点 ID，与 epoch 共同标识一条变更流。 */
    private final String sourceNodeId;
    /** 源节点启动纪元。 */
    private final long epoch;
    /** 纪元内单调事件序号。 */
    private final long seq;
    /** 状态迁移类型，决定 record / health 哪一侧有效。 */
    private final ChangeType changeType;
    /** 事件影响的实例键；删除事件也用它定位墓碑目标。 */
    private final InstanceKey instanceKey;
    /** 实例类事件的负载；健康事件时为 null。 */
    private final InstanceRecord record;
    /** 健康类事件的负载；实例事件时为 null。 */
    private final HealthRecord health;
    /** 统一事件版本，用于接收端与本地状态做新旧比较（健康事件用删除标记位构造）。 */
    private final EventVersion eventVersion;
    /** 事件创建时刻（源节点时钟毫秒），用于日志预算与排障，不参与强一致裁决。 */
    private final long createdAtMs;

    /** 私有构造，统一校验必填字段。 */
    private ChangeEvent(String sourceNodeId, long epoch, long seq, ChangeType changeType,
                        InstanceKey instanceKey, InstanceRecord record, HealthRecord health,
                        EventVersion eventVersion, long createdAtMs) {
        this.sourceNodeId = Objects.requireNonNull(sourceNodeId, "sourceNodeId");
        this.epoch = epoch;
        this.seq = seq;
        this.changeType = Objects.requireNonNull(changeType, "changeType");
        this.instanceKey = Objects.requireNonNull(instanceKey, "instanceKey");
        this.record = record;
        this.health = health;
        this.eventVersion = Objects.requireNonNull(eventVersion, "eventVersion");
        this.createdAtMs = createdAtMs;
    }

    /** 工厂方法：由实例记录构造实例类变更事件。 */
    public static ChangeEvent forRecord(String sourceNodeId, long epoch, long seq, ChangeType changeType,
                                        InstanceRecord record) {
        return new ChangeEvent(sourceNodeId, epoch, seq, changeType, record.key(), record,
                null, record.eventVersion(), record.createdAtMs());
    }

    /** 工厂方法：由健康记录构造健康翻转事件；事件版本按“无实例元数据变更”语义封装。 */
    public static ChangeEvent forHealth(String sourceNodeId, long epoch, long seq, HealthRecord health) {
        return new ChangeEvent(sourceNodeId, epoch, seq, ChangeType.HEALTH_STATUS, health.instanceKey(), null,
                health, EventVersion.from(health.eventVersion(), false), health.eventVersion().physicalMs());
    }

    /** 返回产生该事件的源节点 ID。 */
    public String sourceNodeId() {
        return sourceNodeId;
    }

    /** 返回源节点纪元。 */
    public long epoch() {
        return epoch;
    }

    /** 返回纪元内序号。 */
    public long seq() {
        return seq;
    }

    /** 返回组合后的流位置标识。 */
    public ChangeId changeId() {
        return new ChangeId(epoch, seq);
    }

    /** 返回状态迁移类型。 */
    public ChangeType changeType() {
        return changeType;
    }

    /** 返回事件影响的实例键。 */
    public InstanceKey instanceKey() {
        return instanceKey;
    }

    /** 返回实例负载，可能为 null（健康事件）。 */
    public InstanceRecord record() {
        return record;
    }

    /** 返回健康负载，可能为 null（实例事件）。 */
    public HealthRecord health() {
        return health;
    }

    /** 返回统一事件版本。 */
    public EventVersion eventVersion() {
        return eventVersion;
    }

    /** 返回事件创建时刻的毫秒时间戳。 */
    public long createdAtMs() {
        return createdAtMs;
    }
}
