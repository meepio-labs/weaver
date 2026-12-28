package com.meepio.middleware.weaver.cp.model.persistent;

import java.util.Map;
import java.util.Objects;

/**
 * CP 持久实例（状态机/快照中的权威记录），不可变。
 *
 * <p>与 AP 临时实例的区别：持久实例不受会话/TTL 影响，健康状态不由 CP 保存
 * （健康永远走 AP overlay，不进 Raft），删除必须走 CP 写。</p>
 *
 * <p>{@code resourceVersion} 由状态机在每次实际写入时生成（例如 {@code appliedIndex} 的文本形式），
 * 供客户端做乐观并发与结果核对；{@code updatedAtMs} 来自命令内 {@code proposedAtMs}，
 * 禁止使用各副本本地时钟，保证确定性。</p>
 */
public final class PersistentInstance {
    /** 实例自然键。 */
    private final CpInstanceKey key;
    /** 实例业务属性。 */
    private final PersistentInstanceSpec spec;
    /** 资源版本（状态机生成的确定性版本字符串）。 */
    private final String resourceVersion;
    /** 最后更新时间（毫秒），取命令内的 proposedAtMs。 */
    private final long updatedAtMs;

    private PersistentInstance(CpInstanceKey key, PersistentInstanceSpec spec, String resourceVersion,
                               long updatedAtMs) {
        this.key = Objects.requireNonNull(key, "key");
        this.spec = Objects.requireNonNull(spec, "spec");
        this.resourceVersion = Objects.requireNonNull(resourceVersion, "resourceVersion");
        this.updatedAtMs = updatedAtMs;
    }

    /**
     * 由键、属性与状态元数据构造持久实例记录。
     *
     * @param key             实例键，不能为空
     * @param spec            实例业务属性，不能为空
     * @param resourceVersion 资源版本，不能为空
     * @param updatedAtMs     更新时间（来自命令 proposedAtMs）
     * @return 不可变持久实例记录
     */
    public static PersistentInstance of(CpInstanceKey key, PersistentInstanceSpec spec,
                                        String resourceVersion, long updatedAtMs) {
        return new PersistentInstance(key, spec, resourceVersion, updatedAtMs);
    }

    /** @return 实例自然键 */
    public CpInstanceKey key() {
        return key;
    }

    /** @return 实例业务属性 */
    public PersistentInstanceSpec spec() {
        return spec;
    }

    /** @return 实例稳定标识（来自属性） */
    public String instanceId() {
        return spec.instanceId();
    }

    /** @return 是否启用 */
    public boolean enabled() {
        return spec.enabled();
    }

    /** @return 权重 */
    public int weight() {
        return spec.weight();
    }

    /** @return 元数据（不可变、按 key 排序） */
    public Map<String, String> metadata() {
        return spec.metadata();
    }

    /** @return 协议 */
    public String protocol() {
        return spec.protocol();
    }

    /** @return 可用区 */
    public String zone() {
        return spec.zone();
    }

    /** @return 地域 */
    public String region() {
        return spec.region();
    }

    /** @return 版本 */
    public String version() {
        return spec.version();
    }

    /** @return 实例所属集群 */
    public String cluster() {
        return spec.cluster();
    }

    /** @return 资源版本 */
    public String resourceVersion() {
        return resourceVersion;
    }

    /** @return 最后更新时间（毫秒） */
    public long updatedAtMs() {
        return updatedAtMs;
    }

    /** 基于键、属性、资源版本与更新时间判断相等。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof PersistentInstance)) {
            return false;
        }
        PersistentInstance that = (PersistentInstance) o;
        return updatedAtMs == that.updatedAtMs && key.equals(that.key) && spec.equals(that.spec)
                && resourceVersion.equals(that.resourceVersion);
    }

    /** 与 {@link #equals(Object)} 一致的哈希码。 */
    @Override
    public int hashCode() {
        return Objects.hash(key, spec, resourceVersion, updatedAtMs);
    }
}
