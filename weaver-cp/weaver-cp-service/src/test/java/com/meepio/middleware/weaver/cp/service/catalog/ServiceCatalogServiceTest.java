package com.meepio.middleware.weaver.cp.service.catalog;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyKey;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyRecord;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstance;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;
import com.meepio.middleware.weaver.cp.model.policy.NamespaceConfig;
import com.meepio.middleware.weaver.cp.model.policy.QuotaPolicy;
import com.meepio.middleware.weaver.cp.model.state.CpStateSnapshot;
import com.meepio.middleware.weaver.cp.view.projection.CpProjectionCache;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link ServiceCatalogService} 合并、过滤、游标分页与参数校验测试。 */
class ServiceCatalogServiceTest {
    @Test
    void mergesApAndCpServicesWithNormalizedClusterAndVersions() {
        CpProjectionCache cache = new CpProjectionCache();
        cache.install(snapshotWithOrderAndInventory(42L));
        ServiceCatalogSource source = sourceOf(rev("prod", "order", 7L),
                rev("prod", "pay", 3L), rev("stage", "order", 5L));
        ServiceCatalogService service = new ServiceCatalogService(source, cache);

        ListServicesPage page = service.list(ListServicesQuery.of(null, null, 0, null));

        assertThat(page.hasMore()).isFalse();
        assertThat(page.nextPageToken()).isEmpty();
        assertThat(page.entries()).hasSize(4);
        assertEntry(page.entries().get(0), "prod", "inventory", "default", 0L, 42L);
        assertEntry(page.entries().get(1), "prod", "order", "default", 7L, 42L);
        assertEntry(page.entries().get(2), "prod", "pay", "default", 3L, 0L);
        assertEntry(page.entries().get(3), "stage", "order", "default", 5L, 0L);
    }

    @Test
    void filtersByNamespaceAndServiceNamePrefix() {
        CpProjectionCache cache = new CpProjectionCache();
        cache.install(snapshotWithOrderAndInventory(42L));
        ServiceCatalogSource source = sourceOf(rev("prod", "order", 7L),
                rev("prod", "pay", 3L), rev("stage", "order", 5L));
        ServiceCatalogService service = new ServiceCatalogService(source, cache);

        ListServicesPage page = service.list(ListServicesQuery.of("prod", "o", 0, ""));
        assertThat(page.entries()).hasSize(1);
        assertEntry(page.entries().get(0), "prod", "order", "default", 7L, 42L);

        ListServicesPage none = service.list(ListServicesQuery.of("stage", "p", 0, ""));
        assertThat(none.entries()).isEmpty();
        assertThat(none.nextPageToken()).isEmpty();
    }

    @Test
    void paginatesWithStableCursorTokens() {
        CpProjectionCache cache = new CpProjectionCache();
        cache.install(snapshotWithOrderAndInventory(42L));
        ServiceCatalogSource source = sourceOf(rev("prod", "order", 7L),
                rev("prod", "pay", 3L), rev("stage", "order", 5L));
        ServiceCatalogService service = new ServiceCatalogService(source, cache);

        List<ServiceRef> collected = new ArrayList<ServiceRef>();
        String token = "";
        int pages = 0;
        do {
            ListServicesPage page = service.list(ListServicesQuery.of("", "", 2, token));
            pages++;
            for (ServiceListEntry entry : page.entries()) {
                collected.add(entry.ref());
            }
            token = page.nextPageToken();
        } while (!token.isEmpty());

        assertThat(pages).isEqualTo(2);
        assertThat(collected).containsExactly(ServiceRef.of("prod", "default", "inventory"),
                ServiceRef.of("prod", "default", "order"), ServiceRef.of("prod", "default", "pay"),
                ServiceRef.of("stage", "default", "order"));
    }

    @Test
    void returnsEmptyPageWhenNoServices() {
        ServiceCatalogService service = new ServiceCatalogService(ServiceCatalogSource.empty(),
                new CpProjectionCache());
        ListServicesPage page = service.list(ListServicesQuery.of("", "", 0, ""));
        assertThat(page.entries()).isEmpty();
        assertThat(page.hasMore()).isFalse();
    }

    @Test
    void defaultPageSizeCapsResponseAndSupportsSecondPage() {
        Map<ServiceRef, Long> refs = new HashMap<ServiceRef, Long>();
        for (int i = 0; i < 101; i++) {
            // 递增编号保证按字典序即插入序号排序（svc-000 ... svc-100）。
            refs.put(ServiceRef.of("ns", "default", String.format("svc-%03d", i)), (long) i);
        }
        ServiceCatalogService service = new ServiceCatalogService(manualSource(refs), new CpProjectionCache());

        ListServicesPage first = service.list(ListServicesQuery.of("", "", 0, ""));
        assertThat(first.entries()).hasSize(ServiceCatalogService.DEFAULT_PAGE_SIZE);
        assertThat(first.hasMore()).isTrue();

        ListServicesPage second = service.list(ListServicesQuery.of("", "", 0, first.nextPageToken()));
        assertThat(second.entries()).hasSize(1);
        assertThat(second.entries().get(0).ref()).isEqualTo(ServiceRef.of("ns", "default", "svc-100"));
        assertThat(second.hasMore()).isFalse();
    }

    @Test
    void rejectsInvalidPagingArguments() {
        ServiceCatalogService service = new ServiceCatalogService(ServiceCatalogSource.empty(),
                new CpProjectionCache());
        assertInvalid(() -> service.list(ListServicesQuery.of("", "", -1, "")));
        assertInvalid(() -> service.list(ListServicesQuery.of("", "",
                ServiceCatalogService.MAX_PAGE_SIZE + 1, "")));
        assertInvalid(() -> service.list(ListServicesQuery.of("", "", 10, "%%%")));
        assertInvalid(() -> service.list(ListServicesQuery.of("", "", 10, "bm90LWEtdG9rZW4")));
    }

    private static void assertInvalid(Runnable action) {
        assertThatThrownBy(action::run)
                .isInstanceOf(RegistryException.class)
                .satisfies(e -> assertThat(((RegistryException) e).code())
                        .isEqualTo(ErrorCode.INVALID_ARGUMENT));
    }

    private static void assertEntry(ServiceListEntry entry, String namespace, String serviceName,
                                    String cluster, long apRev, long cpRev) {
        assertThat(entry.ref()).isEqualTo(ServiceRef.of(namespace, "default", serviceName));
        assertThat(entry.apRev()).isEqualTo(apRev);
        assertThat(entry.cpRev()).isEqualTo(cpRev);
    }

    /** 构造包含 prod/order 与 prod/inventory 两个 CP 服务投影的快照。 */
    private static CpStateSnapshot snapshotWithOrderAndInventory(long appliedIndex) {
        CpServiceKey order = CpServiceKey.of("prod", "default", "order");
        CpServiceKey inventory = CpServiceKey.of("prod", "default", "inventory");
        Map<CpInstanceKey, PersistentInstance> instances = new TreeMap<CpInstanceKey, PersistentInstance>();
        PersistentInstance orderInstance = PersistentInstance.of(
                CpInstanceKey.of(order, "10.0.0.1", 8080),
                PersistentInstanceSpec.of("order-1", true, 100, Collections.<String, String>emptyMap(),
                        "grpc", "az1", "cn", "v1", "default"),
                "rv-1", 1000L);
        PersistentInstance inventoryInstance = PersistentInstance.of(
                CpInstanceKey.of(inventory, "10.0.0.2", 8080),
                PersistentInstanceSpec.of("inv-1", true, 100, Collections.<String, String>emptyMap(),
                        "grpc", "az1", "cn", "v1", "default"),
                "rv-2", 1000L);
        instances.put(orderInstance.key(), orderInstance);
        instances.put(inventoryInstance.key(), inventoryInstance);
        return new CpStateSnapshot(instances, new TreeMap<CpServiceKey,
                com.meepio.middleware.weaver.cp.model.policy.ServicePolicy>(),
                new TreeMap<String, NamespaceConfig>(), new TreeMap<String, AclEntry>(),
                new TreeMap<String, QuotaPolicy>(), new TreeMap<IdempotencyKey, IdempotencyRecord>(),
                0L, 0L, appliedIndex);
    }

    /** 单条 (服务引用, apRev) 配对描述，便于以可变参数构造测试数据源。 */
    private static final class RevEntry {
        final ServiceRef ref;
        final long apRev;

        RevEntry(ServiceRef ref, long apRev) {
            this.ref = ref;
            this.apRev = apRev;
        }
    }

    private static RevEntry rev(String namespace, String serviceName, long apRev) {
        return new RevEntry(ServiceRef.of(namespace, "default", serviceName), apRev);
    }

    /** 以 (ref, apRev) 配对序列构造简单数据源。 */
    private static ServiceCatalogSource sourceOf(RevEntry... entries) {
        Map<ServiceRef, Long> map = new HashMap<ServiceRef, Long>();
        for (RevEntry entry : entries) {
            map.put(entry.ref, entry.apRev);
        }
        return manualSource(map);
    }

    private static ServiceCatalogSource manualSource(final Map<ServiceRef, Long> revs) {
        final Set<ServiceRef> refs = Collections.unmodifiableSet(new HashSet<ServiceRef>(revs.keySet()));
        return new ServiceCatalogSource() {
            @Override
            public Set<ServiceRef> serviceRefs() {
                return refs;
            }

            @Override
            public long apRev(ServiceRef ref) {
                Long rev = revs.get(ref);
                return rev == null ? 0L : rev;
            }
        };
    }
}
