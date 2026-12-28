package com.meepio.middleware.weaver.runtime.executor;

/**
 * 分片哈希混合器：对键的 {@code hashCode()} 做 32 位 Murmur3 finalizer（fmix32）混合。
 *
 * <p>为什么不直接使用 {@code hashCode() % shardCount}：对于带固定前缀的字符串/结构化键，
 * 原始哈希低位可能分布不均，直接取模容易导致热点分片。本混合器只做纯整数位运算，
 * 不依赖 JVM 实现、线程安全且可复现；不改变 {@code equals/hashCode} 契约，仅用于分片路由。</p>
 */
public final class ShardHash {
    private ShardHash() {
    }

    /**
     * 混合输入哈希，输出均匀分布的 32 位整型值。
     *
     * @param hashCode 原始哈希值
     * @return 混合后的哈希值
     */
    public static int mix(int hashCode) {
        int h = hashCode;
        h ^= h >>> 16;
        h *= 0x7feb352d;
        h ^= h >>> 15;
        h *= 0x846ca68b;
        h ^= h >>> 16;
        return h;
    }
}
