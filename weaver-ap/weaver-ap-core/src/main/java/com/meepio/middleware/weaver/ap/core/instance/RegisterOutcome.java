package com.meepio.middleware.weaver.ap.core.instance;

import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;

/**
 * 批量注册接口中“单个实例”的处理结果，用于 RegisterAck 逐实例返回明细。
 * <p>
 * 三种互斥结果：
 * <ul>
 *   <li>{@link #idempotent}：内容与已有记录完全一致，不分配 seq、不产生变更事件；</li>
 *   <li>{@link #registered}：新实例注册成功，产生 REGISTER 变更事件；</li>
 *   <li>{@link #metadataUpdated}：同实例内容变更，产生 METADATA_UPDATE 变更事件。</li>
 * </ul>
 * 批量注册允许部分实例为幂等命中、部分实例真正变化，由明细结果区分。
 */
public final class RegisterOutcome {
    /** 处理后的实例记录（幂等命中时为已有记录）。 */
    private final InstanceRecord record;
    /** 是否为幂等命中（内容未变化，未产生 seq/事件）。 */
    private final boolean idempotent;
    /** 是否走的是元数据更新路径（内容变化，产生 METADATA_UPDATE）。 */
    private final boolean metadataUpdated;

    /** 私有构造，统一通过静态工厂表达结果类型。 */
    private RegisterOutcome(InstanceRecord record, boolean idempotent, boolean metadataUpdated) {
        this.record = record;
        this.idempotent = idempotent;
        this.metadataUpdated = metadataUpdated;
    }

    /** 构造“幂等命中”结果：内容相同，不分配 seq。 */
    public static RegisterOutcome idempotent(InstanceRecord record) {
        return new RegisterOutcome(record, true, false);
    }

    /** 构造“新注册”结果：产生 REGISTER 事件。 */
    public static RegisterOutcome registered(InstanceRecord record) {
        return new RegisterOutcome(record, false, false);
    }

    /** 构造“元数据更新”结果：产生 METADATA_UPDATE 事件。 */
    public static RegisterOutcome metadataUpdated(InstanceRecord record) {
        return new RegisterOutcome(record, false, true);
    }

    /** 返回处理后的实例记录。 */
    public InstanceRecord record() {
        return record;
    }

    /** 是否幂等命中。 */
    public boolean idempotent() {
        return idempotent;
    }

    /** 是否触发了元数据更新。 */
    public boolean metadataUpdated() {
        return metadataUpdated;
    }

    /** 该结果是否产生了变更事件（非幂等即产生）。 */
    public boolean producedEvent() {
        return !idempotent;
    }
}
