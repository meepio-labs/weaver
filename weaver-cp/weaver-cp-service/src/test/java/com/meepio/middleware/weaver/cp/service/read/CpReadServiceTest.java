package com.meepio.middleware.weaver.cp.service.read;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.policy.ServicePolicy;
import com.meepio.middleware.weaver.cp.model.state.CpStateSnapshot;
import com.meepio.middleware.weaver.cp.service.api.CpReadInput;
import com.meepio.middleware.weaver.cp.service.api.CpReadOutcome;
import com.meepio.middleware.weaver.cp.service.support.CpTestFixtures;
import com.meepio.middleware.weaver.cp.service.support.FakeCpRaftNode;
import com.meepio.middleware.weaver.cp.view.projection.CpServiceProjection;
import com.meepio.middleware.weaver.cp.view.projection.CpViewState;
import com.meepio.middleware.weaver.cp.view.read.ConsistencyLevel;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link CpReadService} 一致性模式、查询分支与载荷编码集成测试。 */
class CpReadServiceTest {
    /** 测试用 Raft 节点桩。 */
    private FakeCpRaftNode node;
    /** 默认配置（LeaseRead 关闭、自定义读超时）。 */
    private RegistryConfig config;
    /** 被测读服务。 */
    private CpReadService service;

    @BeforeEach
    void setUp() {
        node = new FakeCpRaftNode();
        node.projectionCache().install(CpTestFixtures.richSnapshot(42L));
        config = RegistryConfig.builder().cpReadIndexTimeoutMs(777L).build();
        service = new CpReadService(node, config);
    }

    @Test
    void serviceQueryReturnsPerServiceProjectionAndUsesReadIndexByDefault() {
        CpReadOutcome outcome = service.read(CpReadInput.of("service/prod/order/default", null));

        assertThat(node.readIndexCount).isEqualTo(1);
        assertThat(node.lastReadLevel).isEqualTo(ConsistencyLevel.READ_INDEX);
        assertThat(node.lastReadTimeoutMs).isEqualTo(777L);
        assertThat(outcome.servedConsistency()).isEqualTo(ConsistencyLevel.READ_INDEX);
        assertThat(outcome.cpRev()).isEqualTo(42L);
        CpViewState state = node.projectionCache().state();
        CpServiceProjection projection = state.projection(CpServiceKey.of("prod", "default", "order"));
        assertThat(outcome.payload())
                .isEqualTo(CpReadPayloadCodec.encodeServiceProjection(projection));
    }

    @Test
    void missingServiceReturnsEmptyProjectionWithZeroRev() {
        CpReadOutcome outcome = service.read(CpReadInput.of("service/prod/missing/default", null));
        assertThat(outcome.cpRev()).isZero();
        assertThat(outcome.payload()).isEqualTo(CpReadPayloadCodec.encodeServiceProjection(
                CpServiceProjection.empty(CpServiceKey.of("prod", "default", "missing"))));
    }

    @Test
    void localCacheReadIsPassedThroughAndServedExplicitly() {
        CpReadOutcome outcome = service.read(CpReadInput.of("acl", ConsistencyLevel.LOCAL_CACHE_READ));
        assertThat(node.lastReadLevel).isEqualTo(ConsistencyLevel.LOCAL_CACHE_READ);
        assertThat(outcome.servedConsistency()).isEqualTo(ConsistencyLevel.LOCAL_CACHE_READ);
        assertThat(outcome.cpRev()).isEqualTo(42L);
        assertThat(outcome.payload()).isEqualTo(CpReadPayloadCodec.encodeAclEntries(
                node.projectionCache().state().aclEntries().values()));
    }

    @Test
    void leaseReadDowngradesWhenSwitchDisabledAndStaysWhenEnabled() {
        CpReadOutcome disabled = service.read(CpReadInput.of("namespace/prod", ConsistencyLevel.LEASE_READ));
        assertThat(disabled.servedConsistency()).isEqualTo(ConsistencyLevel.READ_INDEX);
        assertThat(node.lastReadLevel).isEqualTo(ConsistencyLevel.READ_INDEX);

        CpReadService enabledService = new CpReadService(node,
                RegistryConfig.builder().cpLeaseReadEnabled(true).cpReadIndexTimeoutMs(777L).build());
        CpReadOutcome enabled = enabledService.read(CpReadInput.of("namespace/prod", ConsistencyLevel.LEASE_READ));
        assertThat(enabled.servedConsistency()).isEqualTo(ConsistencyLevel.LEASE_READ);
        assertThat(node.lastReadLevel).isEqualTo(ConsistencyLevel.LEASE_READ);
    }

    @Test
    void namespaceQuotaAndAclQueriesReadFromImmutableState() {
        CpViewState state = node.projectionCache().state();
        CpReadOutcome namespace = service.read(CpReadInput.of("namespace/prod", null));
        NamespaceConfig nsConfig = state.namespaces().get("prod");
        assertThat(namespace.payload()).isEqualTo(CpReadPayloadCodec.encodeNamespace(nsConfig));
        assertThat(namespace.cpRev()).isEqualTo(42L);

        // prod/order 没有服务级配额，应回退到通配 prod/*。
        CpReadOutcome quota = service.read(CpReadInput.of("quota/prod/order", null));
        QuotaPolicy wildcard = state.quotaPolicies().get(QuotaPolicy.keyOf("prod", "*"));
        assertThat(quota.payload()).isEqualTo(CpReadPayloadCodec.encodeQuotaPolicy(wildcard));
        assertThat(quota.cpRev()).isEqualTo(42L);

        CpReadOutcome acl = service.read(CpReadInput.of("acl", null));
        assertThat(acl.payload()).isEqualTo(CpReadPayloadCodec.encodeAclEntries(state.aclEntries().values()));
        assertThat(acl.cpRev()).isEqualTo(42L);

        CpReadOutcome probe = service.read(CpReadInput.of("probe/prod/order/default", null));
        assertThat(probe.payload()).isEqualTo(CpReadPayloadCodec.encodeProbePolicy(
                state.probePolicies().get(CpServiceKey.of("prod", "default", "order"))));
        assertThat(probe.cpRev()).isEqualTo(42L);

        CpReadOutcome missingProbe = service.read(CpReadInput.of("probe/prod/missing/default", null));
        assertThat(missingProbe.payload()).isEqualTo(CpReadPayloadCodec.encodeProbePolicy(null));
        assertThat(missingProbe.cpRev()).isEqualTo(42L);
    }

    @Test
    void exactServiceQuotaTakesPrecedenceOverWildcard() {
        TreeMap<CpInstanceKey, PersistentInstance> instances = new TreeMap<CpInstanceKey, PersistentInstance>();
        TreeMap<String, QuotaPolicy> quotas = new TreeMap<String, QuotaPolicy>();
        QuotaPolicy exact = QuotaPolicy.of("prod", "order", 5, 2);
        QuotaPolicy wildcard = QuotaPolicy.of("prod", "*", 100, 10);
        quotas.put(wildcard.key(), wildcard);
        quotas.put(exact.key(), exact);
        node.projectionCache().install(new CpStateSnapshot(instances,
                new TreeMap<CpServiceKey, ServicePolicy>(), new TreeMap<String, NamespaceConfig>(),
                new TreeMap<String, AclEntry>(), quotas,
                new TreeMap<com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyKey,
                        com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyRecord>(),
                0L, 0L, 43L));
        CpReadOutcome outcome = service.read(CpReadInput.of("quota/prod/order", null));
        assertThat(outcome.payload()).isEqualTo(CpReadPayloadCodec.encodeQuotaPolicy(exact));
    }

    @Test
    void invalidQueryFailsBeforeReadIndexAndConsensusErrorPropagates() {
        assertThatThrownBy(() -> service.read(CpReadInput.of("bogus", null)))
                .isInstanceOf(RegistryException.class)
                .satisfies(e -> assertThat(((RegistryException) e).code())
                        .isEqualTo(ErrorCode.INVALID_ARGUMENT));
        assertThat(node.readIndexCount).isZero();

        RegistryException notLeader = new RegistryException(ErrorCode.NOT_LEADER, "not leader");
        node.readIndexFailure = notLeader;
        assertThatThrownBy(() -> service.read(CpReadInput.of("acl", null))).isSameAs(notLeader);
    }
}
