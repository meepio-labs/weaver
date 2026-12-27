package com.meepio.middleware.weaver.ap.core.api;

import com.meepio.middleware.weaver.ap.model.instance.InstanceKey;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 心跳确认结果（HeartbeatAck 的业务投影）。
 * <p>
 * 心跳只做纯续租，不会产生 changeId 或广播；但服务端可能发现客户端上报的某些实例
 * 已不在本地账本中（如被 TTL 清理、被源驱逐等），这些 {@code missingInstanceKeys}
 * 需要 SDK 主动走重新注册流程恢复，避免客户端误以为实例仍在册。
 */
public final class HeartbeatResult {
    /** 心跳中携带但服务端已不存在的实例键列表，SDK 需要对这些实例重新注册。 */
    private final List<InstanceKey> missingInstanceKeys;

    /** 构造时做防御性拷贝并包装为不可变列表，避免外部修改调用方集合。 */
    public HeartbeatResult(List<InstanceKey> missingInstanceKeys) {
        this.missingInstanceKeys = Collections.unmodifiableList(new ArrayList<InstanceKey>(missingInstanceKeys));
    }

    /** 返回缺失实例键的不可变列表。 */
    public List<InstanceKey> missingInstanceKeys() {
        return missingInstanceKeys;
    }

    /** 是否存在需要 SDK 重新注册的实例，便于调用方快速分支处理。 */
    public boolean hasMissing() {
        return !missingInstanceKeys.isEmpty();
    }
}
