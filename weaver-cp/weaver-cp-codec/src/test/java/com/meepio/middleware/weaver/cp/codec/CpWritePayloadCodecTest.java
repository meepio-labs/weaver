package com.meepio.middleware.weaver.cp.codec;

import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceDelete;
import com.meepio.middleware.weaver.cp.model.command.payload.PersistentInstanceWrite;
import com.meepio.middleware.weaver.cp.model.persistent.CpInstanceKey;
import com.meepio.middleware.weaver.cp.model.persistent.CpServiceKey;
import com.meepio.middleware.weaver.cp.model.persistent.PersistentInstanceSpec;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 轻量 CP 编解码模块单测：验证持久实例写入/删除载荷的规范编码可往返且与客户端 SDK 共用同一套字节格式。
 */
class CpWritePayloadCodecTest {
    /** 测试服务键。 */
    private static final CpServiceKey SERVICE = CpServiceKey.of("default", "default", "orders");
    /** 测试实例键。 */
    private static final CpInstanceKey INSTANCE = CpInstanceKey.of(SERVICE, "10.0.0.1", 8080);

    /** 持久实例写入载荷经公开门面编码后可被同一门面按操作类型解码还原。 */
    @Test
    void encodesAndDecodesPersistentInstanceWrite() {
        Map<String, String> metadata = new LinkedHashMap<String, String>();
        metadata.put("transportType", "native");
        metadata.put("rpc.weight", "1.5");
        PersistentInstanceSpec spec = PersistentInstanceSpec.of("inst-1", true, 2, metadata,
                "native", "zone-a", "region-a", "1.0.0", "default");
        byte[] encoded = CpWritePayloadCodec.encode(PersistentInstanceWrite.of(INSTANCE, spec));
        PersistentInstanceWrite decoded = (PersistentInstanceWrite) CpWritePayloadCodec.decode(
                CpOperation.PUT_PERSISTENT_INSTANCE, encoded);
        assertThat(decoded.key()).isEqualTo(INSTANCE);
        assertThat(decoded.spec().instanceId()).isEqualTo("inst-1");
        assertThat(decoded.spec().enabled()).isTrue();
        assertThat(decoded.spec().weight()).isEqualTo(2);
        assertThat(decoded.spec().metadata()).containsEntry("transportType", "native")
                .containsEntry("rpc.weight", "1.5");
        assertThat(decoded.spec().protocol()).isEqualTo("native");
        assertThat(decoded.spec().zone()).isEqualTo("zone-a");
        assertThat(decoded.spec().region()).isEqualTo("region-a");
        assertThat(decoded.spec().version()).isEqualTo("1.0.0");
    }

    /** 持久实例删除载荷编码后可还原实例键。 */
    @Test
    void encodesAndDecodesPersistentInstanceDelete() {
        byte[] encoded = CpWritePayloadCodec.encode(PersistentInstanceDelete.of(INSTANCE));
        PersistentInstanceDelete decoded = (PersistentInstanceDelete) CpWritePayloadCodec.decode(
                CpOperation.DELETE_PERSISTENT_INSTANCE, encoded);
        assertThat(decoded.key()).isEqualTo(INSTANCE);
    }
}
