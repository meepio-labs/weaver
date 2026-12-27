package com.meepio.middleware.weaver.cp.model.idempotency;

import java.util.Objects;

/**
 * 幂等键：{@code (principalId, idempotencyKey)} 二元组。
 *
 * <p>把主体纳入 key，避免不同业务主体使用相同幂等键时互相碰撞/读到他人结果；
 * 实现 {@link Comparable} 保证幂等表持久化与摘要遍历顺序稳定。</p>
 *
 * <p>线程安全：不可变值对象。</p>
 */
public final class IdempotencyKey implements Comparable<IdempotencyKey> {
    /** 主体标识，非空。 */
    private final String principalId;
    /** 客户端幂等键，非空。 */
    private final String idempotencyKey;

    private IdempotencyKey(String principalId, String idempotencyKey) {
        this.principalId = Objects.requireNonNull(principalId, "principalId");
        this.idempotencyKey = Objects.requireNonNull(idempotencyKey, "idempotencyKey");
        if (principalId.isEmpty() || idempotencyKey.isEmpty()) {
            throw new IllegalArgumentException("principalId and idempotencyKey must not be empty");
        }
    }

    /**
     * 构造幂等键。
     *
     * @param principalId    主体标识，非空
     * @param idempotencyKey 幂等键，非空
     * @return 不可变幂等键
     */
    public static IdempotencyKey of(String principalId, String idempotencyKey) {
        return new IdempotencyKey(principalId, idempotencyKey);
    }

    /** @return 主体标识 */
    public String principalId() {
        return principalId;
    }

    /** @return 客户端幂等键 */
    public String idempotencyKey() {
        return idempotencyKey;
    }

    /** 先按主体、再按幂等键字典序比较。 */
    @Override
    public int compareTo(IdempotencyKey other) {
        int c = principalId.compareTo(other.principalId);
        if (c != 0) {
            return c;
        }
        return idempotencyKey.compareTo(other.idempotencyKey);
    }

    /** 基于主体与幂等键判断相等。 */
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof IdempotencyKey)) {
            return false;
        }
        IdempotencyKey that = (IdempotencyKey) o;
        return principalId.equals(that.principalId) && idempotencyKey.equals(that.idempotencyKey);
    }

    /** 与 {@link #equals(Object)} 一致的哈希码。 */
    @Override
    public int hashCode() {
        return Objects.hash(principalId, idempotencyKey);
    }

    /** 可读文本形式：{@code principalId::idempotencyKey}。 */
    @Override
    public String toString() {
        return principalId + "::" + idempotencyKey;
    }
}
