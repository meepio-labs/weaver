package com.meepio.middleware.weaver.ap.core.session;

import com.meepio.middleware.weaver.ap.model.instance.DeleteReason;
import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import com.meepio.middleware.weaver.foundation.hlc.Hlc;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * 已被会话清理流程认领的“过期会话”，携带执行条件删除所需的全部信息。
 * <p>
 * Fast path（OpenSession 断开宽限期到期）与 Slow path（TTL 兜底扫描）都先通过
 * {@code claim} 生成该对象，再据此对每个绑定实例做条件删除：
 * 只有当实例仍归属此 {@code sessionId/sourceNodeId/epoch} 且事件版本未被更新时才真正删除并生成墓碑，
 * 避免误删同端点的新注册记录。
 */
public final class SessionExpiry {
    /** 被清理的会话 ID。 */
    private final String sessionId;
    /** 会话所属源节点 ID，条件删除归属校验字段之一。 */
    private final String sourceNodeId;
    /** 会话 epoch，跨节点重启隔离旧会话的关键校验字段。 */
    private final long epoch;
    /** 该会话名下已绑定的实例键集合（按插入顺序去重保存）。 */
    private final Set<InstanceKey> ownedKeys;
    /** 用于本次条件删除的 HLC 版本，必须晚于实例当前事件版本才能删除成功。 */
    private final Hlc deletionHlc;
    /** 删除原因（宽限期超时或 TTL 过期），写入墓碑便于审计。 */
    private final DeleteReason deleteReason;

    /** 构造时对实例键集合做防御性拷贝 + 不可变包装。 */
    public SessionExpiry(String sessionId, String sourceNodeId, long epoch, Set<InstanceKey> ownedKeys,
                         Hlc deletionHlc, DeleteReason deleteReason) {
        this.sessionId = sessionId;
        this.sourceNodeId = sourceNodeId;
        this.epoch = epoch;
        this.ownedKeys = Collections.unmodifiableSet(new LinkedHashSet<InstanceKey>(ownedKeys));
        this.deletionHlc = deletionHlc;
        this.deleteReason = deleteReason;
    }

    /** 返回被清理会话 ID。 */
    public String sessionId() {
        return sessionId;
    }

    /** 返回会话所属源节点 ID。 */
    public String sourceNodeId() {
        return sourceNodeId;
    }

    /** 返回会话 epoch。 */
    public long epoch() {
        return epoch;
    }

    /** 返回待条件删除的实例键不可变集合。 */
    public Set<InstanceKey> ownedKeys() {
        return ownedKeys;
    }

    /** 返回本次删除使用的 HLC。 */
    public Hlc deletionHlc() {
        return deletionHlc;
    }

    /** 返回删除原因。 */
    public DeleteReason deleteReason() {
        return deleteReason;
    }
}
