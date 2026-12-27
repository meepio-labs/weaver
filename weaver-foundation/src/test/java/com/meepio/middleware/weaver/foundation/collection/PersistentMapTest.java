package com.meepio.middleware.weaver.foundation.collection;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link PersistentMap} 单测：用 TreeMap 作为参考模型做随机操作对拍，
 * 并验证旧不可变快照不会被后续写入影响、null 值被拒绝。
 */
class PersistentMapTest {
    /** 随机 2000 次 put/remove 与 TreeMap 结果始终一致（size、entries、keySet、get、containsKey）。 */
    @Test
    void putAndRemoveMatchTreeMapSemantics() {
        PersistentMap<Integer, String> map = PersistentMap.empty();
        TreeMap<Integer, String> reference = new TreeMap<Integer, String>();
        Random random = new Random(42L);
        for (int i = 0; i < 2000; i++) {
            int key = random.nextInt(300);
            if (random.nextBoolean()) {
                String value = "v" + i;
                map = map.put(key, value);
                reference.put(key, value);
            } else {
                map = map.remove(key);
                reference.remove(key);
            }
            assertThat(map.size()).isEqualTo(reference.size());
        }
        assertThat(map.entries()).containsExactlyElementsOf(reference.entrySet());
        assertThat(map.keySet()).containsExactlyElementsOf(reference.keySet());
        for (Map.Entry<Integer, String> entry : reference.entrySet()) {
            assertThat(map.get(entry.getKey())).isEqualTo(entry.getValue());
            assertThat(map.containsKey(entry.getKey())).isTrue();
        }
        assertThat(map.containsKey(-1)).isFalse();
    }

    /** 验证写入产生新根，旧快照引用内容保持不变（O(1) 快照语义基础）。 */
    @Test
    void oldSnapshotReferenceIsUnchangedAfterMutation() {
        PersistentMap<String, String> empty = PersistentMap.empty();
        PersistentMap<String, String> one = empty.put("a", "1");
        PersistentMap<String, String> two = one.put("b", "2");

        assertThat(empty.size()).isZero();
        assertThat(one.size()).isEqualTo(1);
        assertThat(one.get("b")).isNull();
        assertThat(two.size()).isEqualTo(2);
        assertThat(two.get("a")).isEqualTo("1");
    }

    /** 验证放入 null 值直接抛 NullPointerException（快速失败约束）。 */
    @Test
    void rejectsNullValue() {
        assertThatThrownBy(() -> PersistentMap.<String, String>empty().put("a", null))
                .isInstanceOf(NullPointerException.class);
    }
}
