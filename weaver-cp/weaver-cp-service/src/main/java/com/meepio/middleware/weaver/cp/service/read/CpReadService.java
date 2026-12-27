package com.meepio.middleware.weaver.cp.service.read;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServiceProbePolicy;
import com.meepio.middleware.weaver.cp.raft.node.CpRaftNode;
import com.meepio.middleware.weaver.cp.service.api.CpReadInput;
import com.meepio.middleware.weaver.cp.service.api.CpReadOutcome;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;
import com.meepio.middleware.weaver.cp.view.read.ConsistencyLevel;
import com.meepio.middleware.weaver.cp.view.read.CpReadConsistencyPolicy;

import java.util.Objects;

/**
 * CP 读服务：按请求一致性等级执行 Raft 读屏障，再从本地不可变投影编码查询结果。
 *
 * <p>读一致性语义（对齐设计 §8.5）：</p>
 * <ul>
 *   <li><b>READ_INDEX（默认）</b>：调用 {@link CpRaftNode#readIndex} 获取 readIndex 并等待本地 apply 追平，
 *       之后读取的本地投影保证线性一致；非 Leader 直接返回 {@code NOT_LEADER}；</li>
 *   <li><b>LOCAL_CACHE_READ</b>：显式 opt-in，不要求 Leader、不做读屏障，直接读本地缓存，
 *       存在最终一致传播窗口；用于高频查询与 ACL 缓存；</li>
 *   <li><b>LEASE_READ</b>：可选开关（{@code cpLeaseReadEnabled}），开关关闭时按策略自动降级为 READ_INDEX；
 *       开关开启时租约有效性由 JRaft 内部校验并在失效时回退 ReadOnlySafe。
 *       注意：JRaft 内部回退对上层不可见，{@link CpReadOutcome#servedConsistency()} 返回的是
 *       策略计算出的生效等级（开关开启时为 LEASE_READ），实际租约回落由底层保证安全语义。</li>
 * </ul>
 *
 * <p>读版本 {@code cpRev} 口径：</p>
 * <ul>
 *   <li>SERVICE 查询：返回该服务投影的 per-service {@code cpRev}（未变更为 0），与合并视图/推送版本口径一致；</li>
 *   <li>NAMESPACE / QUOTA / ACL / PROBE 查询：返回本次读取所观察到视图的全局 {@code appliedIndex}。</li>
 * </ul>
 *
 * <p>线程安全：无可变状态，可多线程并发调用。</p>
 */
public final class CpReadService {
    /** CP Raft 节点，不能为空。 */
    private final CpRaftNode raftNode;
    /** 集中配置（读超时、LeaseRead 开关），不能为空。 */
    private final RegistryConfig config;

    /**
     * 构造 CP 读服务。
     *
     * @param raftNode CP Raft 节点，不能为空
     * @param config   注册中心配置，不能为空
     */
    public CpReadService(CpRaftNode raftNode, RegistryConfig config) {
        this.raftNode = Objects.requireNonNull(raftNode, "raftNode");
        this.config = Objects.requireNonNull(config, "config");
    }

    /**
     * 执行一次 CP 查询。
     *
     * <p>完整流程：</p>
     * <ol>
     *   <li>解析查询表达式（非法直接抛 {@code INVALID_ARGUMENT}，不触发 Raft 读屏障）；</li>
     *   <li>按策略计算实际生效的读一致性等级；</li>
     *   <li>调用 {@link CpRaftNode#readIndex(ConsistencyLevel, long)} 完成读屏障与本地 apply 追平；</li>
 *   <li>读取不可变 {@link CpViewState} 引用（保证一次查询内版本一致）；</li>
 *   <li>按查询种类读取投影并编码为确定性载荷；</li>
 *   <li>组装 {@link CpReadOutcome}（载荷 + cpRev + 生效读模式）。</li>
     * </ol>
     *
     * @param input 读取入参，不能为空
     * @return 查询结果与生效读模式
     * @throws RegistryException 参数非法或共识层/读超时错误
     */
    public CpReadOutcome read(CpReadInput input) {
        Objects.requireNonNull(input, "input");
        // 先解析查询：语法错误不浪费一次 Raft ReadIndex，也避免非 Leader 节点掩盖参数错误。
        CpQuery query = CpQueryParser.parse(input.query());
        ConsistencyLevel requested = CpReadConsistencyPolicy.requestedOrDefault(input.consistency());
        // LeaseRead 依赖显式开关；开关关闭时降级为 READ_INDEX（实际租约有效性由 JRaft 内部保证）。
        ConsistencyLevel served = CpReadConsistencyPolicy.effective(requested,
                config.cpLeaseReadEnabled(), config.cpLeaseReadEnabled());
        // readIndex 返回时本地状态机已 apply 追平（LOCAL_CACHE_READ 直接返回本地 appliedIndex）。
        raftNode.readIndex(served, config.cpReadIndexTimeoutMs());
        CpViewState state = raftNode.projectionCache().state();
        byte[] payload;
        long cpRev;
        switch (query.kind()) {
            case SERVICE: {
                CpServiceKey key = CpServiceKey.of(query.namespace(), query.serviceName(), query.cluster());
                CpServiceProjection projection = state.projection(key);
                payload = CpReadPayloadCodec.encodeServiceProjection(projection);
                cpRev = projection.cpRev();
                break;
            }
            case NAMESPACE: {
                NamespaceConfig namespaceConfig = state.namespaces().get(query.namespace());
                payload = CpReadPayloadCodec.encodeNamespace(namespaceConfig);
                cpRev = state.appliedIndex();
                break;
            }
            case QUOTA: {
                QuotaPolicy quotaPolicy = resolveQuotaPolicy(state, query.namespace(), query.serviceName());
                payload = CpReadPayloadCodec.encodeQuotaPolicy(quotaPolicy);
                cpRev = state.appliedIndex();
                break;
            }
            case ACL: {
                payload = CpReadPayloadCodec.encodeAclEntries(state.aclEntries().values());
                cpRev = state.appliedIndex();
                break;
            }
            case PROBE: {
                CpServiceKey key = CpServiceKey.of(query.namespace(), query.serviceName(), query.cluster());
                ServiceProbePolicy probePolicy = state.probePolicies().get(key);
                payload = CpReadPayloadCodec.encodeProbePolicy(probePolicy);
                cpRev = state.appliedIndex();
                break;
            }
            default:
                // 枚举扩展后忘记补分支属于实现缺陷，显式抛 INTERNAL 而不是静默返回空载荷。
                throw new RegistryException(ErrorCode.INTERNAL,
                        "unsupported CP query kind: " + query.kind());
        }
        return CpReadOutcome.of(payload, cpRev, served);
    }

    /**
     * 解析生效配额策略：服务级配置优先，缺失时回退命名空间通配（{@code *}）配置。
     *
     * <p>口径必须与 {@code CpViewState#resolveQuotaPolicy} 保持一致，避免读路径与管理面结果不一致。</p>
     *
     * @param state       CP 视图状态，不能为空
     * @param namespace   命名空间，不能为空
     * @param serviceName 服务名，可为 {@code *}
     * @return 生效配额策略；均未配置时返回 null
     */
    private static QuotaPolicy resolveQuotaPolicy(CpViewState state, String namespace, String serviceName) {
        QuotaPolicy exact = state.quotaPolicies().get(QuotaPolicy.keyOf(namespace, serviceName));
        if (exact != null) {
            return exact;
        }
        return state.quotaPolicies().get(QuotaPolicy.keyOf(namespace, "*"));
    }
}
