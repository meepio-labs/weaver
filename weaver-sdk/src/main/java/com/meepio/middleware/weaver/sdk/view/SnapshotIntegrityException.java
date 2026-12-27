package com.meepio.middleware.weaver.sdk.view;

/**
 * 快照完整性校验异常：分片元数据不一致、分片越界、校验和不匹配或反序列化失败时抛出。
 *
 * <p>该异常只用于 SDK 内部“丢弃当前分片并回退完整快照拉取”的控制流，不直接暴露给业务；
 * 捕获方必须清理残留分片状态，避免坏分片影响下一次快照重组。</p>
 */
public final class SnapshotIntegrityException extends RuntimeException {
    /**
     * 以错误描述构造异常。
     *
     * @param message 错误描述
     */
    public SnapshotIntegrityException(String message) {
        super(message);
    }

    /**
     * 以错误描述与根因构造异常。
     *
     * @param message 错误描述
     * @param cause   根因
     */
    public SnapshotIntegrityException(String message, Throwable cause) {
        super(message, cause);
    }
}
