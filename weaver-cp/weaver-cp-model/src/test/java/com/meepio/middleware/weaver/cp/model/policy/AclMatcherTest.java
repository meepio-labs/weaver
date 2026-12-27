package com.meepio.middleware.weaver.cp.model.policy;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link AclMatcher} 单测：覆盖未配置默认放行、通配、显式拒绝优先与已配置白名单默认拒绝语义。
 */
class AclMatcherTest {

    /** 未配置任何 ACL 时默认放行。 */
    @Test
    void emptyEntriesAllowByDefault() {
        assertThat(AclMatcher.isAllowed(Collections.<AclEntry>emptyList(), "alice", "ns", "orders", "WRITE"))
                .isTrue();
        assertThat(AclMatcher.isAllowed(null, "alice", "ns", "orders", "WRITE")).isTrue();
    }

    /** 通配主体/命名空间/服务/动作命中允许；已配置 ACL 时无命中默认拒绝（白名单语义）。 */
    @Test
    void wildcardAllowAndDefaultDenyWhenAclConfigured() {
        List<AclEntry> entries = Collections.singletonList(
                AclEntry.of("e1", "alice", "ns", "orders", "WRITE", true));
        assertThat(AclMatcher.isAllowed(entries, "alice", "ns", "orders", "WRITE")).isTrue();
        assertThat(AclMatcher.isAllowed(entries, "bob", "ns", "orders", "WRITE")).isFalse();
        assertThat(AclMatcher.isAllowed(entries, "alice", "ns", "orders", "READ")).isFalse();
        assertThat(AclMatcher.isAllowed(entries, "alice", "other", "orders", "WRITE")).isFalse();

        List<AclEntry> wildcard = Collections.singletonList(
                AclEntry.of("e2", "*", "*", "*", "READ", true));
        assertThat(AclMatcher.isAllowed(wildcard, "anyone", "ns", "payments", "READ")).isTrue();
        assertThat(AclMatcher.isAllowed(wildcard, "anyone", "ns", "payments", "WRITE")).isFalse();
    }

    /** 显式拒绝优先于允许，即使同时存在匹配的允许条目。 */
    @Test
    void explicitDenyOverridesAllow() {
        List<AclEntry> entries = Arrays.asList(
                AclEntry.of("allow-all", "alice", "ns", "*", "*", true),
                AclEntry.of("deny-admin", "alice", "ns", "orders", "ADMIN", false));
        assertThat(AclMatcher.isAllowed(entries, "alice", "ns", "orders", "WRITE")).isTrue();
        assertThat(AclMatcher.isAllowed(entries, "alice", "ns", "orders", "ADMIN")).isFalse();
        assertThat(AclMatcher.isAllowed(entries, "alice", "ns", "payments", "ADMIN")).isTrue();
    }
}
