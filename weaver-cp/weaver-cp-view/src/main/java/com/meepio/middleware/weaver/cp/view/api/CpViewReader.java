package com.meepio.middleware.weaver.cp.view.api;

import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;

import java.util.Collection;
import java.util.Map;
import java.util.Optional;

/**
 * CP 只读投影视图 API：供合并视图装配、CP 查询与管理面读取。
 *
 * <p>本接口读取的是各节点本地已 apply 的 CP 投影缓存，属于最终一致读取；
 * 强一致查询必须通过 Raft ReadIndex/LeaseRead 在读前确认索引后再读取。</p>
 */
public interface CpViewReader {

    /** @return 当前不可变视图状态引用 */
    CpViewState state();

    /** @return 当前最近应用的 Raft appliedIndex */
    long appliedIndex();

    /**
     * 取服务投影（不存在时返回 cpRev=0 的空投影）。
     *
     * @param serviceKey 服务键，不能为空
     * @return 服务投影（不为 null）
     */
    CpServiceProjection serviceProjection(CpServiceKey serviceKey);

    /**
     * 取某服务 CP 投影版本。
     *
     * @param serviceKey 服务键，不能为空
     * @return per-service cpRev（未变更为 0）
     */
    long serviceCpRev(CpServiceKey serviceKey);

    /**
     * 取某服务下全部持久实例。
     *
     * @param serviceKey 服务键，不能为空
     * @return 有序只读实例映射（可能为空）
     */
    Map<CpInstanceKey, PersistentInstance> persistentInstances(CpServiceKey serviceKey);

    /**
     * 取某服务策略。
     *
     * @param serviceKey 服务键，不能为空
     * @return 策略可选值
     */
    Optional<ServicePolicy> servicePolicy(CpServiceKey serviceKey);

    /**
     * 取命名空间配置。
     *
     * @param namespace 命名空间
     * @return 配置可选值
     */
    Optional<NamespaceConfig> namespaceConfig(String namespace);

    /** @return 全部 ACL 条目（只读集合） */
    Collection<AclEntry> aclEntries();

    /**
     * 解析某服务适用的配额策略（服务级优先，回退命名空间通配）。
     *
     * @param namespace   命名空间
     * @param serviceName 服务名
     * @return 配额策略可选值
     */
    Optional<QuotaPolicy> quotaPolicy(String namespace, String serviceName);
}
