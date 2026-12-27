package com.meepio.middleware.weaver.cp.raft.idempotency;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyKey;
import com.meepio.middleware.weaver.cp.model.idempotency.IdempotencyRecord;
import com.meepio.middleware.weaver.cp.model.result.CpWriteResult;
import org.junit.jupiter.api.Test;

import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 幂等表单测：验证确定性时间窗口 GC、数量上限淘汰、恢复序号延续与响应体上限判定。
 */
class IdempotencyTableTest {
    /** 构造固定成功结果。 */
    private static CpWriteResult result() {
        return CpWriteResult.ok(new byte[0], 10L, "10");
    }

    /** 写入后可查询，记录序号从 1 严格递增。 */
    @Test
    void putAndFindAssignsMonotonicSequence() {
        IdempotencyTable table = new IdempotencyTable(IdempotencyPolicy.of(10_000L, 10, 1024));
        IdempotencyKey key = IdempotencyKey.of("alice", "k1");
        IdempotencyRecord record = table.put(key, "hash-1", result(), 100L);

        assertThat(record.recordSeq()).isEqualTo(1L);
        assertThat(record.proposedAtMs()).isEqualTo(100L);
        assertThat(table.find(key)).contains(record);
        assertThat(table.find(IdempotencyKey.of("alice", "missing"))).isEmpty();
        assertThat(table.nextSequence()).isEqualTo(1L);
        assertThat(table.estimatedBytes()).isEqualTo(record.estimatedBytes());
    }

    /** 时间窗口 GC 严格以 proposedAtMs 差值判定，差等于窗口不过期，超过窗口才清理。 */
    @Test
    void gcUsesProposedAtWatermarkOnly() {
        IdempotencyTable table = new IdempotencyTable(IdempotencyPolicy.of(1000L, 10, 1024));
        IdempotencyKey key = IdempotencyKey.of("alice", "k1");
        table.put(key, "h", result(), 1000L);

        assertThat(table.gc(2000L)).isZero();
        assertThat(table.find(key)).isPresent();
        assertThat(table.gc(2001L)).isEqualTo(1);
        assertThat(table.find(key)).isEmpty();
        assertThat(table.totalGcRemoved()).isEqualTo(1L);
        assertThat(table.estimatedBytes()).isZero();
        // 水位回退不会误差已写入记录（差值为负）。
        table.put(key, "h", result(), 5000L);
        assertThat(table.gc(1000L)).isZero();
        assertThat(table.find(key)).isPresent();
    }

    /** 超过数量上限时按 (proposedAtMs, recordSeq) 最旧优先淘汰，并保留本次新写入键。 */
    @Test
    void capacityEvictsOldestButKeepsNewlyInserted() {
        IdempotencyTable table = new IdempotencyTable(IdempotencyPolicy.of(100_000L, 2, 1024));
        IdempotencyKey k1 = IdempotencyKey.of("alice", "k1");
        IdempotencyKey k2 = IdempotencyKey.of("alice", "k2");
        IdempotencyKey k3 = IdempotencyKey.of("alice", "k3");
        IdempotencyKey backdated = IdempotencyKey.of("alice", "k0");
        table.put(k1, "h1", result(), 100L);
        table.put(k2, "h2", result(), 200L);
        table.put(k3, "h3", result(), 300L);

        assertThat(table.find(k1)).isEmpty();
        assertThat(table.find(k2)).isPresent();
        assertThat(table.find(k3)).isPresent();
        assertThat(table.size()).isEqualTo(2);

        // 新写入记录的 proposedAtMs 比现有记录更小，容量淘汰仍必须保留它，避免幂等立即失效。
        table.put(backdated, "h0", result(), 50L);
        assertThat(table.size()).isEqualTo(2);
        assertThat(table.find(backdated)).isPresent();
        assertThat(table.find(k3)).isPresent();
        assertThat(table.find(k2)).isEmpty();
    }

    /** 从快照恢复后记录、字节计数与序号延续一致，下一个序号大于恢复前最大序号。 */
    @Test
    void restoreRebuildsIndexesAndContinuesSequence() {
        IdempotencyTable original = new IdempotencyTable(IdempotencyPolicy.of(100_000L, 10, 1024));
        IdempotencyKey k1 = IdempotencyKey.of("alice", "k1");
        IdempotencyKey k2 = IdempotencyKey.of("alice", "k2");
        original.put(k1, "h1", result(), 100L);
        original.put(k2, "h2", result(), 200L);

        IdempotencyTable restored = new IdempotencyTable(IdempotencyPolicy.of(100_000L, 10, 1024));
        restored.restore(new TreeMap<IdempotencyKey, IdempotencyRecord>(original.records()), original.nextSequence());

        assertThat(restored.records()).isEqualTo(original.records());
        assertThat(restored.estimatedBytes()).isEqualTo(original.estimatedBytes());
        assertThat(restored.nextSequence()).isEqualTo(2L);
        assertThat(restored.put(IdempotencyKey.of("alice", "k3"), "h3", result(), 300L).recordSeq())
                .isEqualTo(3L);
        // 恢复后的淘汰索引可用：时间窗口 GC 能正确删除旧记录。
        assertThat(restored.gc(300L + 100_001L)).isEqualTo(3);
    }

    /** 响应体大小守卫：长度大于上限才拒绝，等于上限允许。 */
    @Test
    void responseGuardRejectsOnlyWhenExceedingLimit() {
        IdempotencyPolicy policy = IdempotencyPolicy.of(1000L, 10, 3);
        CpWriteResult atLimit = CpWriteResult.ok(new byte[]{1, 2, 3}, 1L, "1");
        CpWriteResult overLimit = CpWriteResult.ok(new byte[]{1, 2, 3, 4}, 1L, "1");
        CpWriteResult failure = CpWriteResult.failure(ErrorCode.INVALID_ARGUMENT, "bad");

        assertThat(IdempotencyResponseGuard.exceeds(atLimit, policy)).isFalse();
        assertThat(IdempotencyResponseGuard.exceeds(overLimit, policy)).isTrue();
        assertThat(IdempotencyResponseGuard.exceeds(failure, policy)).isFalse();
        assertThat(policy.isExpired(1000L, 0L)).isFalse();
        assertThat(policy.isExpired(1001L, 0L)).isTrue();
    }
}
