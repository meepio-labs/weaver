package com.meepio.middleware.weaver.server.probe;

/**
 * 单次健康探测结果（不可变值对象）。
 *
 * <p>延迟用于指标统计（毫秒）；失败时 {@code detail} 记录可读原因，便于日志与排障。</p>
 *
 * @since 0.1.0
 */
public final class ProbeResult {
    /** 本次探测是否成功。 */
    private final boolean success;
    /** 本次探测耗时（毫秒，非负）。 */
    private final long latencyMs;
    /** 失败原因或附加说明（可为空串）。 */
    private final String detail;

    /**
     * 构造探测结果。
     *
     * @param success   是否成功
     * @param latencyMs 耗时（毫秒），负数按 0 归一
     * @param detail    说明，可为 null
     */
    public ProbeResult(boolean success, long latencyMs, String detail) {
        this.success = success;
        this.latencyMs = Math.max(0L, latencyMs);
        this.detail = detail == null ? "" : detail;
    }

    /** 构造成功结果。 */
    public static ProbeResult success(long latencyMs) {
        return new ProbeResult(true, latencyMs, "");
    }

    /** 构造失败结果。 */
    public static ProbeResult failure(long latencyMs, String detail) {
        return new ProbeResult(false, latencyMs, detail);
    }

    /** @return 是否成功 */
    public boolean success() {
        return success;
    }

    /** @return 耗时（毫秒） */
    public long latencyMs() {
        return latencyMs;
    }

    /** @return 说明（非 null） */
    public String detail() {
        return detail;
    }
}
