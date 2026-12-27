package com.meepio.middleware.weaver.cp.service.api;

import com.meepio.middleware.weaver.cp.view.read.ConsistencyLevel;

import java.util.Arrays;

/**
 * CP 读取服务的出参：查询结果载荷、读到的 CP 版本与实际生效的读一致性等级。
 *
 * <p>查询结果缺失（如命名空间/配额/服务策略不存在）以空结果编码表达，不抛业务异常；
 * 查询语法非法抛 {@code RegistryException(INVALID_ARGUMENT)}，Raft 读失败抛对应可重试错误。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class CpReadOutcome {
    /** 查询结果的确定性二进制编码，不能为空（可为空数组）。 */
    private final byte[] payload;
    /** 本次读取对应的 CP 版本（Raft appliedIndex）。 */
    private final long cpRev;
    /** 实际生效的读一致性等级，不能为空。 */
    private final ConsistencyLevel servedConsistency;

    private CpReadOutcome(byte[] payload, long cpRev, ConsistencyLevel servedConsistency) {
        this.payload = Arrays.copyOf(payload, payload.length);
        this.cpRev = cpRev;
        this.servedConsistency = servedConsistency;
    }

    /**
     * 构造读取出参。
     *
     * @param payload           查询结果载荷，不能为空
     * @param cpRev             读取对应的 CP 版本
     * @param servedConsistency 实际生效的读一致性等级，不能为空
     * @return 不可变出参
     */
    public static CpReadOutcome of(byte[] payload, long cpRev, ConsistencyLevel servedConsistency) {
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        if (servedConsistency == null) {
            throw new IllegalArgumentException("servedConsistency must not be null");
        }
        return new CpReadOutcome(payload, cpRev, servedConsistency);
    }

    /** @return 查询结果载荷的防御性拷贝 */
    public byte[] payload() {
        return Arrays.copyOf(payload, payload.length);
    }

    /** @return 本次读取对应的 CP 版本 */
    public long cpRev() {
        return cpRev;
    }

    /** @return 实际生效的读一致性等级 */
    public ConsistencyLevel servedConsistency() {
        return servedConsistency;
    }
}

