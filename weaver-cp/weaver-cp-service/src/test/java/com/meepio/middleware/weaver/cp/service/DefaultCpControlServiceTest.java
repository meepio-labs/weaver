package com.meepio.middleware.weaver.cp.service;

import com.meepio.middleware.weaver.common.config.RegistryConfig;
import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.command.payload.NamespaceWrite;
import com.meepio.middleware.weaver.cp.model.result.CpApplyResult;
import com.meepio.middleware.weaver.cp.model.result.CpWriteResult;
import com.meepio.middleware.weaver.cp.raft.codec.CpWritePayloadCodec;
import com.meepio.middleware.weaver.cp.service.api.CpReadInput;
import com.meepio.middleware.weaver.cp.service.api.CpReadOutcome;
import com.meepio.middleware.weaver.cp.service.api.CpWriteInput;
import com.meepio.middleware.weaver.cp.service.api.CpWriteOutcome;
import com.meepio.middleware.weaver.cp.service.catalog.ListServicesPage;
import com.meepio.middleware.weaver.cp.service.catalog.ListServicesQuery;
import com.meepio.middleware.weaver.cp.service.catalog.ServiceCatalogSource;
import com.meepio.middleware.weaver.cp.service.support.FakeCpRaftNode;
import com.meepio.middleware.weaver.cp.view.read.ConsistencyLevel;
import com.meepio.middleware.weaver.testing.clock.ManualClock;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/** {@link DefaultCpControlService} 门面装配与三类能力委托测试。 */
class DefaultCpControlServiceTest {
    @Test
    void delegatesWriteReadAndListServices() {
        FakeCpRaftNode node = new FakeCpRaftNode();
        final CpWriteResult result = CpWriteResult.ok(new byte[] {7}, 11L, "rv-11");
        node.proposeHandler = command -> CpApplyResult.of(result, Collections.emptySet(), false);
        ManualClock clock = new ManualClock(8888L);
        DefaultCpControlService service = new DefaultCpControlService(node, RegistryConfig.defaults(),
                clock, ServiceCatalogSource.empty());

        byte[] payload = CpWritePayloadCodec.encode(NamespaceWrite.of("prod", "desc", true));
        CpWriteOutcome write = service.write(CpWriteInput.of(CpOperation.PUT_NAMESPACE.name(), payload,
                "key-1", "", "alice"));
        assertThat(write.result()).isEqualTo(result);
        assertThat(node.lastCommand.proposedAtMs()).isEqualTo(8888L);

        CpReadOutcome read = service.read(CpReadInput.of("acl", ConsistencyLevel.LOCAL_CACHE_READ));
        assertThat(read.servedConsistency()).isEqualTo(ConsistencyLevel.LOCAL_CACHE_READ);

        ListServicesPage page = service.listServices(ListServicesQuery.of("", "", 0, ""));
        assertThat(page.entries()).isEmpty();
    }
}
