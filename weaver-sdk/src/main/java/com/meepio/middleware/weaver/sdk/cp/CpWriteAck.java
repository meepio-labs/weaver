package com.meepio.middleware.weaver.sdk.cp;

/**
 * CP 写操作成功回执（putPersistentInstance / deletePersistentInstance 共用）。
 *
 * <p>语义说明：只有服务端返回 {@code OK} 时才会构造本对象；任何业务失败（参数非法、
 * 权限不足、配额超限、非 Leader、幂等冲突等）都由 SDK 抛出携带权威错误码的
 * {@code com.meepio.middleware.weaver.common.error.RegistryException}，不返回失败回执。</p>
 *
 * <p>线程安全：不可变值对象；payload 在构造与读取时做防御性拷贝。</p>
 */
public final class CpWriteAck {
    /** 本次写入对应的 CP 版本（Raft appliedIndex）。 */
    private final long cpRev;
    /** 资源版本（服务端状态机生成的版本字符串；可能为空串）。 */
    private final String resourceVersion;
    /** 服务端返回的业务响应体字节（当前持久实例写入/删除为空数组）。 */
    private final byte[] payload;

    /**
     * 构造 CP 写成功回执。
     *
     * @param cpRev           CP 版本
     * @param resourceVersion 资源版本，可为 null（归一化为空串）
     * @param payload         响应体，可为 null（归一化为空数组）
     */
    public CpWriteAck(long cpRev, String resourceVersion, byte[] payload) {
        this.cpRev = cpRev;
        this.resourceVersion = resourceVersion == null ? "" : resourceVersion;
        this.payload = payload == null ? new byte[0] : payload.clone();
    }

    /** @return CP 版本（Raft appliedIndex） */
    public long cpRev() {
        return cpRev;
    }

    /** @return 资源版本（可能为空串） */
    public String resourceVersion() {
        return resourceVersion;
    }

    /** @return 响应体字节的防御性拷贝 */
    public byte[] payload() {
        return payload.clone();
    }

    /** @return 响应体字节长度 */
    public int payloadLength() {
        return payload.length;
    }

    /** @return 可读摘要，便于日志排查 */
    @Override
    public String toString() {
        return "CpWriteAck{cpRev=" + cpRev + ", resourceVersion='" + resourceVersion
                + "', payloadLength=" + payload.length + '}';
    }
}
