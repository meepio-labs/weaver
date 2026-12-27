package com.meepio.middleware.weaver.server.grpc.mapping;

import com.meepio.middleware.weaver.cp.service.catalog.ListServicesQuery;
import com.meepio.middleware.weaver.cp.service.catalog.ServiceRef;
import com.meepio.middleware.weaver.cp.view.read.ConsistencyLevel;
import com.meepio.middleware.weaver.proto.ConsistencyMode;
import com.meepio.middleware.weaver.proto.CpWriteRequest;
import com.meepio.middleware.weaver.proto.ListServicesRequest;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link CpProtoMapper} 单测：验证枚举双向显式映射、写请求载荷透传、
 * 服务目录查询条件转换以及 uint32 页码溢出保护。
 */
class CpProtoMapperTest {
    /** 验证 proto 一致性枚举双向映射，未指定/未识别值归一化为 null（交由默认读模式处理）。 */
    @Test
    void consistencyMappingIsExplicitAndLossless() {
        assertThat(CpProtoMapper.toConsistencyLevel(ConsistencyMode.READ_INDEX))
                .isEqualTo(ConsistencyLevel.READ_INDEX);
        assertThat(CpProtoMapper.toConsistencyLevel(ConsistencyMode.LOCAL_CACHE))
                .isEqualTo(ConsistencyLevel.LOCAL_CACHE_READ);
        assertThat(CpProtoMapper.toConsistencyLevel(ConsistencyMode.LEASE))
                .isEqualTo(ConsistencyLevel.LEASE_READ);
        assertThat(CpProtoMapper.toConsistencyLevel(ConsistencyMode.CONSISTENCY_MODE_UNSPECIFIED))
                .isNull();
        assertThat(CpProtoMapper.toConsistencyLevel(ConsistencyMode.UNRECOGNIZED)).isNull();

        assertThat(CpProtoMapper.toConsistencyMode(ConsistencyLevel.READ_INDEX))
                .isEqualTo(ConsistencyMode.READ_INDEX);
        assertThat(CpProtoMapper.toConsistencyMode(ConsistencyLevel.LOCAL_CACHE_READ))
                .isEqualTo(ConsistencyMode.LOCAL_CACHE);
        assertThat(CpProtoMapper.toConsistencyMode(ConsistencyLevel.LEASE_READ))
                .isEqualTo(ConsistencyMode.LEASE);
        assertThatThrownBy(() -> CpProtoMapper.toConsistencyMode(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /** 验证写请求字段完整透传，且 principal 暂按空串交由服务层归一化为匿名主体。 */
    @Test
    void writeInputCopiesAllFields() {
        byte[] payload = new byte[]{1, 2, 3};
        com.meepio.middleware.weaver.cp.service.api.CpWriteInput input =
                CpProtoMapper.toWriteInput(CpWriteRequest.newBuilder()
                        .setOperation("REGISTER_PERSISTENT")
                        .setPayload(com.google.protobuf.ByteString.copyFrom(payload))
                        .setIdempotencyKey("idem-1")
                        .setRequestHash("hash-1")
                        .build());
        assertThat(input.operation()).isEqualTo("REGISTER_PERSISTENT");
        assertThat(input.payload()).isEqualTo(payload);
        assertThat(input.idempotencyKey()).isEqualTo("idem-1");
        assertThat(input.requestHash()).isEqualTo("hash-1");
        assertThat(input.principal()).isEmpty();
    }

    /** 验证目录查询条件转换，并拒绝超出 int 范围的 uint32 page_size。 */
    @Test
    void listServicesQueryMapsPagingAndRejectsOverflow() {
        ListServicesQuery query = CpProtoMapper.toListServicesQuery(ListServicesRequest.newBuilder()
                .setNamespace("prod")
                .setPrefix("order")
                .setPageSize(50)
                .setPageToken("token-1")
                .build());
        assertThat(query.namespace()).isEqualTo("prod");
        assertThat(query.prefix()).isEqualTo("order");
        assertThat(query.pageSize()).isEqualTo(50);
        assertThat(query.pageToken()).isEqualTo("token-1");

        assertThatThrownBy(() -> CpProtoMapper.toListServicesQuery(ListServicesRequest.newBuilder()
                .setPageSize((int) 0xFFFFFFFFL)
                .build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("page_size");
    }

    /** 验证服务引用转 proto 服务键时字段顺序与归一化后的 cluster 一致。 */
    @Test
    void serviceRefMapsToProtoServiceKey() {
        ServiceRef ref = ServiceRef.of("prod", "orders", "");
        com.meepio.middleware.weaver.proto.ServiceKey key = CpProtoMapper.toProto(ref);
        assertThat(key.getNamespace()).isEqualTo("prod");
        assertThat(key.getServiceName()).isEqualTo("orders");
        assertThat(key.getCluster()).isEqualTo("default");
    }
}
