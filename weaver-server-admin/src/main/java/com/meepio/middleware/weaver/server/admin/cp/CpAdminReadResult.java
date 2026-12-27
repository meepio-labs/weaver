package com.meepio.middleware.weaver.server.admin.cp;

/**
 * CP 管理读结果：查询载荷字节 + cpRev + 实际生效的一致性等级。
 *
 * <p>载荷为 CP 读服务输出的确定性编码字节，管理 HTTP 层以 Base64 输出，不解释其内部结构，
 * 避免在管理模块复制一份 CP 载荷编解码逻辑。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 *
 * @since 0.1.0
 */
public final class CpAdminReadResult {
    /** 查询结果载荷字节。 */
    private final byte[] payload;
    /** 读到的 CP 版本（Raft appliedIndex / 服务投影版本）。 */
    private final long cpRev;
    /** 实际生效的一致性等级名。 */
    private final String servedConsistency;

    /**
     * 构造 CP 管理读结果。
     *
     * @param payload           查询载荷字节，不能为空引用（可为空数组）
     * @param cpRev             CP 版本，不能为负数
     * @param servedConsistency 实际生效的一致性等级名，不能为空白
     */
    public CpAdminReadResult(byte[] payload, long cpRev, String servedConsistency) {
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        if (cpRev < 0L) {
            throw new IllegalArgumentException("cpRev must not be negative: " + cpRev);
        }
        if (servedConsistency == null || servedConsistency.trim().isEmpty()) {
            throw new IllegalArgumentException("servedConsistency must not be empty");
        }
        this.payload = payload.clone();
        this.cpRev = cpRev;
        this.servedConsistency = servedConsistency.trim();
    }

    /** @return 查询结果载荷字节的防御性拷贝 */
    public byte[] payload() {
        return payload.clone();
    }

    /** @return CP 版本 */
    public long cpRev() {
        return cpRev;
    }

    /** @return 实际生效的一致性等级名 */
    public String servedConsistency() {
        return servedConsistency;
    }
}
