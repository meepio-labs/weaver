package com.meepio.middleware.weaver.ap.push.coalesce;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link DirtyCoalescer} 单测：验证窗口内合并取最新版本、到期才可 drain、
 * 以及乱序低版本标记不会回退待推版本。
 */
class DirtyCoalescerTest {
    /** 同一 key 多次 mark 只保留一条待推记录，版本取最大，到期后按 key 分批 drain。 */
    @Test
    void marksWithinWindowCollapseToLatestVersionsAndDrainOnDue() {
        DirtyCoalescer<String> coalescer = new DirtyCoalescer<String>(200L);
        coalescer.mark("svc-a", 1L, 10L, 1_000L);
        coalescer.mark("svc-a", 2L, 10L, 1_050L);
        coalescer.mark("svc-b", 1L, 11L, 1_100L);

        assertThat(coalescer.pendingCount()).isEqualTo(2);
        assertThat(coalescer.drainDue(1_199L)).isEmpty();

        List<DirtyEntry<String>> drained = coalescer.drainDue(1_200L);
        assertThat(drained).hasSize(1);
        assertThat(drained.get(0).key()).isEqualTo("svc-a");
        assertThat(drained.get(0).apRev()).isEqualTo(2L);
        assertThat(drained.get(0).cpRev()).isEqualTo(10L);
        assertThat(drained.get(0).dueAtMs()).isEqualTo(1_200L);

        List<DirtyEntry<String>> second = coalescer.drainDue(1_300L);
        assertThat(second).hasSize(1);
        assertThat(second.get(0).key()).isEqualTo("svc-b");
        assertThat(coalescer.pendingCount()).isZero();
    }

    /** 后到的低版本 mark 不得回退已有 apRev/cpRev。 */
    @Test
    void lowerVersionMarkNeverRewindsPendingVersions() {
        DirtyCoalescer<String> coalescer = new DirtyCoalescer<String>(100L);
        coalescer.mark("svc", 5L, 7L, 0L);
        coalescer.mark("svc", 4L, 6L, 10L);

        DirtyEntry<String> entry = coalescer.drainDue(100L).get(0);
        assertThat(entry.apRev()).isEqualTo(5L);
        assertThat(entry.cpRev()).isEqualTo(7L);
    }
}
