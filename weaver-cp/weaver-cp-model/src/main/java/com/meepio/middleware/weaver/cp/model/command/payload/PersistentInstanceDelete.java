package com.meepio.middleware.weaver.cp.model.command.payload;

import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;

import java.util.Objects;

/**
 * 持久实例删除载荷：声明要删除的实例自然键。
 *
 * <p>删除是幂等的：实例不存在时状态机返回成功且无受影响服务，避免重试导致额外推送。</p>
 */
public final class PersistentInstanceDelete implements CpWritePayload {
    /** 待删除实例的自然键，非空。 */
    private final CpInstanceKey key;

    private PersistentInstanceDelete(CpInstanceKey key) {
        this.key = Objects.requireNonNull(key, "key");
    }

    /**
     * 构造持久实例删除载荷。
     *
     * @param key 实例键，非空
     * @return 不可变载荷
     */
    public static PersistentInstanceDelete of(CpInstanceKey key) {
        return new PersistentInstanceDelete(key);
    }

    @Override
    public CpOperation operation() {
        return CpOperation.DELETE_PERSISTENT_INSTANCE;
    }

    /** @return 实例键 */
    public CpInstanceKey key() {
        return key;
    }
}
