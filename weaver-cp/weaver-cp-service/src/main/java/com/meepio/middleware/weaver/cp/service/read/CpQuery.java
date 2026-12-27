package com.meepio.middleware.weaver.cp.service.read;

import java.util.Objects;

/**
 * CP 查询对象：{@code CpReadInput.query} 路径语法解析后的结构化表示。
 *
 * <p>支持五种查询：</p>
 * <ul>
 *   <li>{@link Kind#SERVICE}：查某服务的 CP 投影（策略 + 持久实例，使用 CP cluster 口径，空串表示默认）；</li>
 *   <li>{@link Kind#NAMESPACE}：查命名空间配置；</li>
 *   <li>{@link Kind#QUOTA}：查生效配额策略（服务级优先，回退通配 {@code *}）；</li>
 *   <li>{@link Kind#ACL}：查全部 ACL 条目；</li>
 *   <li>{@link Kind#PROBE}：查服务级主动健康探测策略（只返回策略配置，不含健康状态）。</li>
 * </ul>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class CpQuery {
    /** 查询种类枚举：后续按枚举分支编码与读取，不依赖字符串比较。 */
    public enum Kind {
        /** 单服务 CP 投影查询。 */
        SERVICE,
        /** 命名空间配置查询。 */
        NAMESPACE,
        /** 配额策略查询。 */
        QUOTA,
        /** 全部 ACL 条目查询。 */
        ACL,
        /** 服务级探测策略查询。 */
        PROBE
    }

    /** 查询种类，不能为空。 */
    private final Kind kind;
    /** 命名空间（SERVICE/NAMESPACE/QUOTA 使用）；无意义时为空串。 */
    private final String namespace;
    /** 服务名（SERVICE/QUOTA 使用，QUOTA 可为 {@code *}）；无意义时为空串。 */
    private final String serviceName;
    /** CP 集群/分组（SERVICE/PROBE 使用；空串表示 CP 默认 cluster）；无意义时为空串。 */
    private final String cluster;

    private CpQuery(Kind kind, String namespace, String serviceName, String cluster) {
        this.kind = Objects.requireNonNull(kind, "kind");
        this.namespace = namespace == null ? "" : namespace;
        this.serviceName = serviceName == null ? "" : serviceName;
        this.cluster = cluster == null ? "" : cluster;
    }

    /**
     * 构造单服务 CP 投影查询。
     *
     * @param namespace   命名空间，非空
     * @param serviceName 服务名，非空
     * @param cluster     CP 集群/分组，空串表示默认 cluster（由解析器保证非 null）
     * @return 不可变查询对象
     */
    public static CpQuery service(String namespace, String serviceName, String cluster) {
        return new CpQuery(Kind.SERVICE, requireText(namespace, "namespace"),
                requireText(serviceName, "serviceName"), cluster);
    }

    /**
     * 构造命名空间配置查询。
     *
     * @param namespace 命名空间，非空
     * @return 不可变查询对象
     */
    public static CpQuery namespace(String namespace) {
        return new CpQuery(Kind.NAMESPACE, requireText(namespace, "namespace"), "", "");
    }

    /**
     * 构造配额策略查询。
     *
     * @param namespace   命名空间，非空
     * @param serviceName 服务名，非空（可为 {@code *} 表示命名空间通配配额）
     * @return 不可变查询对象
     */
    public static CpQuery quota(String namespace, String serviceName) {
        return new CpQuery(Kind.QUOTA, requireText(namespace, "namespace"),
                requireText(serviceName, "serviceName"), "");
    }

    /**
     * 构造全部 ACL 条目查询。
     *
     * @return 不可变查询对象
     */
    public static CpQuery acl() {
        return new CpQuery(Kind.ACL, "", "", "");
    }

    /**
     * 构造服务级探测策略查询。
     *
     * @param namespace   命名空间，非空
     * @param serviceName 服务名，非空
     * @param cluster     CP 集群/分组，空串表示默认 cluster
     * @return 不可变查询对象
     */
    public static CpQuery probe(String namespace, String serviceName, String cluster) {
        return new CpQuery(Kind.PROBE, requireText(namespace, "namespace"),
                requireText(serviceName, "serviceName"), cluster);
    }

    /** @return 查询种类 */
    public Kind kind() {
        return kind;
    }

    /** @return 命名空间（无意义时为空串） */
    public String namespace() {
        return namespace;
    }

    /** @return 服务名（无意义时为空串） */
    public String serviceName() {
        return serviceName;
    }

    /** @return CP cluster（仅 SERVICE 有意义，空串表示默认 cluster） */
    public String cluster() {
        return cluster;
    }

    /** 校验必填文本字段非空，用于各静态工厂保持参数约束一致。 */
    private static String requireText(String value, String field) {
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value;
    }
}
