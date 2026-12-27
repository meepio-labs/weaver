package com.meepio.middleware.weaver.cp.service.api;

import com.meepio.middleware.weaver.cp.view.read.ConsistencyLevel;

/**
 * CP 读取服务的入参（与传输层无关的领域请求对象）。
 *
 * <p>{@code query} 使用轻量路径语法描述查询对象，由 {@code CpQueryParser} 解析：</p>
 * <pre>
 * service/{namespace}/{serviceName}[/{cluster}]  查询单服务 CP 投影（策略 + 持久实例）
 * namespace/{namespace}                          查询命名空间配置
 * quota/{namespace}/{serviceName}                查询生效配额策略（&lt;serviceName&gt; 可为 *）
 * acl                                            查询全部 ACL 条目
 * </pre>
 *
 * <p>{@code consistency} 为 null 或未指定时按默认 {@code READ_INDEX} 处理。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class CpReadInput {
    /** 查询表达式，不能为空。 */
    private final String query;
    /** 请求的读一致性等级，可为 null（按默认 READ_INDEX 处理）。 */
    private final ConsistencyLevel consistency;

    private CpReadInput(String query, ConsistencyLevel consistency) {
        this.query = query;
        this.consistency = consistency;
    }

    /**
     * 构造读取入参。
     *
     * @param query       查询表达式，不能为空
     * @param consistency 读一致性等级，可为 null
     * @return 不可变入参对象
     */
    public static CpReadInput of(String query, ConsistencyLevel consistency) {
        return new CpReadInput(query, consistency);
    }

    /** @return 查询表达式 */
    public String query() {
        return query;
    }

    /** @return 读一致性等级（可能为 null） */
    public ConsistencyLevel consistency() {
        return consistency;
    }
}

