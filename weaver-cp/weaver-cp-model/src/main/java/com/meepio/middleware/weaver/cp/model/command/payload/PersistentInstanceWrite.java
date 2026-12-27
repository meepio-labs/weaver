package com.meepio.middleware.weaver.cp.model.command.payload;

import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;

import java.util.Objects;

/**
 * 持久实例写入载荷：声明要创建或更新的实例键与业务属性。
 *
 * <p>状态机 apply 时根据实例键判断是创建还是更新，并使用日志的
 * {@code proposedAtMs} 生成 {@code updatedAtMs}、使用 {@code appliedIndex} 生成
 * {@code resourceVersion}，载荷本身不携带这两个字段。</p>
 */
public final class PersistentInstanceWrite implements CpWritePayload {
    /** 实例自然键，非空。 */
    private final CpInstanceKey key;
    /** 实例业务属性，非空。 */
    private final PersistentInstanceSpec spec;

    private PersistentInstanceWrite(CpInstanceKey key, PersistentInstanceSpec spec) {
        this.key = Objects.requireNonNull(key, "key");
        this.spec = Objects.requireNonNull(spec, "spec");
    }

    /**
     * 构造持久实例写入载荷。
     *
     * @param key  实例键，非空
     * @param spec 实例属性，非空
     * @return 不可变载荷
     */
    public static PersistentInstanceWrite of(CpInstanceKey key, PersistentInstanceSpec spec) {
        return new PersistentInstanceWrite(key, spec);
    }

    @Override
    public CpOperation operation() {
        return CpOperation.PUT_PERSISTENT_INSTANCE;
    }

    /** @return 实例键 */
    public CpInstanceKey key() {
        return key;
    }

    /** @return 实例属性 */
    public PersistentInstanceSpec spec() {
        return spec;
    }
}
