package com.meepio.middleware.weaver.ap.push.view;

import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 对外下发给订阅客户端的合并服务快照（业务可见视图）。
 * <p>
 * 刻意与 {@code InternalApSnapshot} 分离为不同类型：墓碑、anchor、epoch/seq、健康 overlay 明细
 * 等内部同步元数据永远不会出现在这里。两者不共享序列化结构，避免字段误透传。
 * <p>
 * 版本二元组 {@code (apRev, cpRev)} 只在“同一个接入节点 + 同一个客户端连接”内具备去重意义；
 * SDK 切换节点或重连后必须丢弃本地旧二元组、以新连接首帧快照为基线。
 */
public final class ClientServiceSnapshot {
    /** 快照对应服务键。 */
    private final ServiceKey serviceKey;
    /** 服务级 AP 本地版本（本节点单调）。 */
    private final long apRev;
    /**
     * 该服务 CP 投影最近一次变更时的 Raft appliedIndex（0 表示该服务尚无 CP 数据）。
     *
     * <p>值域是全局 appliedIndex，但按服务语义只在本服务 CP 投影变化时推进，
     * 避免无关服务的 CP 写造成伪更新（设计 §8.4）。</p>
     */
    private final long cpRev;
    /** 客户端可见实例视图列表（已过滤墓碑）。 */
    private final List<ClientInstanceView> instances;
    /** 客户端可见服务级策略投影（非 null；未配置 CP 策略时为默认策略）。 */
    private final ClientServicePolicy policy;
    /** 视图摘要（稳定序列化后 SHA-256），用于 SDK 校验与诊断。 */
    private final String viewDigest;

    /**
     * 构造不可变快照（兼容旧调用：无服务策略投影时使用默认策略）。
     *
     * @param serviceKey 服务键，不能为空
     * @param apRev      AP 本地版本
     * @param cpRev      该服务 CP 投影版本
     * @param instances  客户端可见实例视图列表，不能为空（可为空列表）
     * @param viewDigest 视图摘要
     */
    public ClientServiceSnapshot(ServiceKey serviceKey, long apRev, long cpRev,
                                 List<ClientInstanceView> instances, String viewDigest) {
        this(serviceKey, apRev, cpRev, instances, ClientServicePolicy.defaultPolicy(), viewDigest);
    }

    /**
     * 构造不可变快照：对实例列表做防御性拷贝并包装为不可变。
     *
     * @param serviceKey 服务键，不能为空
     * @param apRev      AP 本地版本
     * @param cpRev      该服务 CP 投影版本
     * @param instances  客户端可见实例视图列表，不能为空（可为空列表）
     * @param policy     服务级策略投影，不能为空
     * @param viewDigest 视图摘要
     */
    public ClientServiceSnapshot(ServiceKey serviceKey, long apRev, long cpRev,
                                 List<ClientInstanceView> instances, ClientServicePolicy policy,
                                 String viewDigest) {
        this.serviceKey = serviceKey;
        this.apRev = apRev;
        this.cpRev = cpRev;
        this.instances = Collections.unmodifiableList(new ArrayList<ClientInstanceView>(instances));
        this.policy = policy == null ? ClientServicePolicy.defaultPolicy() : policy;
        this.viewDigest = viewDigest;
    }

    /** 返回服务键。 */
    public ServiceKey serviceKey() {
        return serviceKey;
    }

    /** 返回 AP 版本。 */
    public long apRev() {
        return apRev;
    }

    /** 返回 CP 版本。 */
    public long cpRev() {
        return cpRev;
    }

    /** 返回实例视图不可变列表。 */
    public List<ClientInstanceView> instances() {
        return instances;
    }

    /** 返回客户端可见服务级策略投影（非 null）。 */
    public ClientServicePolicy policy() {
        return policy;
    }

    /** 返回视图摘要。 */
    public String viewDigest() {
        return viewDigest;
    }
}
