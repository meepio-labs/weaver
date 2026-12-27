package com.meepio.middleware.weaver.ap.sync.gap;

import com.meepio.middleware.weaver.ap.model.change.ChangeEvent;
import com.meepio.middleware.weaver.ap.model.change.ChangeType;
import com.meepio.middleware.weaver.ap.model.instance.EventVersion;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRecord;
import com.meepio.middleware.weaver.ap.model.instance.InstanceRegistration;
import com.meepio.middleware.weaver.ap.model.instance.ServiceKey;
import com.meepio.middleware.weaver.testing.fixture.InstanceFixtures;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link GapBuffer} 单测：验证乱序缓冲按 seq 有序回放、重复/跨 epoch 拒绝，
 * 以及容量溢出后清空并返回 OVERFLOW 触发上层快照降级。
 */
class GapBufferTest {
    /** 测试服务键。 */
    private static final ServiceKey SERVICE = InstanceFixtures.service("gap");
    /** 测试实例注册请求。 */
    private static final InstanceRegistration REG = InstanceFixtures.registration(SERVICE, "10.0.0.1", 8080);

    /** 构造指定 epoch/seq 的注册变更事件，事件版本随 seq 递增。 */
    private static ChangeEvent event(long epoch, long seq) {
        InstanceRecord record = InstanceRecord.registered(REG.instanceKey(), "inst-" + seq, "node-b", epoch, seq,
                "sess-b", REG, EventVersion.of(1000L + seq, 0L, "node-b", false), 1000L + seq);
        return ChangeEvent.forRecord("node-b", epoch, seq, ChangeType.REGISTER, record);
    }

    /** 乱序投递后按 appliedSeq 之后升序回放；重复 seq 与跨 epoch 事件被拒绝。 */
    @Test
    void buffersOutOfOrderAndReplaysInStrictSequenceOrderAfterAppliedSeq() {
        GapBuffer buffer = new GapBuffer(7L, 10);
        assertThat(buffer.offer(event(7L, 3L))).isEqualTo(GapBuffer.OfferResult.BUFFERED);
        assertThat(buffer.offer(event(7L, 1L))).isEqualTo(GapBuffer.OfferResult.BUFFERED);
        assertThat(buffer.offer(event(7L, 2L))).isEqualTo(GapBuffer.OfferResult.BUFFERED);
        assertThat(buffer.offer(event(7L, 2L))).isEqualTo(GapBuffer.OfferResult.DUPLICATE);
        assertThat(buffer.offer(event(8L, 1L))).isEqualTo(GapBuffer.OfferResult.EPOCH_MISMATCH);
        assertThat(buffer.size()).isEqualTo(3);

        List<ChangeEvent> replayed = buffer.replayFrom(1L);
        assertThat(replayed).extracting(ChangeEvent::seq).containsExactly(2L, 3L);
    }

    /** 超过容量时立即标记溢出、清空缓冲，后续投递继续返回 OVERFLOW。 */
    @Test
    void overflowDropsBufferAndSignalsSnapshotEscalation() {
        GapBuffer buffer = new GapBuffer(7L, 2);
        assertThat(buffer.offer(event(7L, 1L))).isEqualTo(GapBuffer.OfferResult.BUFFERED);
        assertThat(buffer.offer(event(7L, 2L))).isEqualTo(GapBuffer.OfferResult.BUFFERED);
        assertThat(buffer.offer(event(7L, 3L))).isEqualTo(GapBuffer.OfferResult.OVERFLOW);
        assertThat(buffer.overflowed()).isTrue();
        assertThat(buffer.size()).isZero();
        assertThat(buffer.replayFrom(0L)).isEmpty();
        assertThat(buffer.offer(event(7L, 4L))).isEqualTo(GapBuffer.OfferResult.OVERFLOW);
    }
}
