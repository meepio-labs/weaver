package com.meepio.middleware.weaver.cp.model.command.payload;

import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.policy.AclEntry;

import java.util.Objects;

/**
 * ACL 条目写入载荷：按 {@code entryId} 创建或覆盖一条 ACL 策略。
 */
public final class AclEntryWrite implements CpWritePayload {
    /** ACL 条目，非空。 */
    private final AclEntry entry;

    private AclEntryWrite(AclEntry entry) {
        this.entry = Objects.requireNonNull(entry, "entry");
    }

    /**
     * 构造 ACL 写入载荷。
     *
     * @param entry ACL 条目，非空
     * @return 不可变载荷
     */
    public static AclEntryWrite of(AclEntry entry) {
        return new AclEntryWrite(entry);
    }

    @Override
    public CpOperation operation() {
        return CpOperation.PUT_ACL_ENTRY;
    }

    /** @return ACL 条目 */
    public AclEntry entry() {
        return entry;
    }
}
