package com.meepio.middleware.weaver.foundation.serialize;

import com.meepio.middleware.weaver.proto.InstanceView;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link StableSerializer} 单测：验证 SHA-256 结果符合标准向量，
 * 且 protobuf map 字段无论写入顺序如何都序列化为相同字节与摘要。
 */
class StableSerializerTest {
    /** SHA-256("abc") 应等于 NIST 标准测试向量。 */
    @Test
    void sha256MatchesKnownVector() {
        assertThat(StableSerializer.sha256Hex("abc".getBytes(java.nio.charset.StandardCharsets.UTF_8)))
                .isEqualTo("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    }

    /** 插入顺序不同的 metadata 经稳定序列化后字节与摘要完全一致。 */
    @Test
    void mapSerializationIsDeterministicRegardlessOfInsertionOrder() {
        Map<String, String> first = new LinkedHashMap<String, String>();
        first.put("zone", "a");
        first.put("version", "1");
        Map<String, String> second = new LinkedHashMap<String, String>();
        second.put("version", "1");
        second.put("zone", "a");

        InstanceView left = InstanceView.newBuilder().setInstanceId("i-1").putAllMetadata(first).build();
        InstanceView right = InstanceView.newBuilder().setInstanceId("i-1").putAllMetadata(second).build();

        assertThat(StableSerializer.serialize(left)).isEqualTo(StableSerializer.serialize(right));
        assertThat(StableSerializer.sha256Hex(left)).isEqualTo(StableSerializer.sha256Hex(right));
    }
}
