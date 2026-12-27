package com.meepio.middleware.weaver.cp.service.read;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link CpQueryParser} 语法解析与非法输入覆盖测试。 */
class CpQueryParserTest {
    @Test
    void parsesServiceQueryWithDefaultAndExplicitCluster() {
        CpQuery defaultCluster = CpQueryParser.parse("service/prod/order");
        assertThat(defaultCluster.kind()).isEqualTo(CpQuery.Kind.SERVICE);
        assertThat(defaultCluster.namespace()).isEqualTo("prod");
        assertThat(defaultCluster.serviceName()).isEqualTo("order");
        assertThat(defaultCluster.cluster()).isEmpty();

        CpQuery explicitCluster = CpQueryParser.parse("service/prod/order/gray");
        assertThat(explicitCluster.kind()).isEqualTo(CpQuery.Kind.SERVICE);
        assertThat(explicitCluster.cluster()).isEqualTo("gray");
    }

    @Test
    void parsesNamespaceQuotaAndAclQueries() {
        CpQuery ns = CpQueryParser.parse("namespace/prod");
        assertThat(ns.kind()).isEqualTo(CpQuery.Kind.NAMESPACE);
        assertThat(ns.namespace()).isEqualTo("prod");

        CpQuery quota = CpQueryParser.parse("quota/prod/*");
        assertThat(quota.kind()).isEqualTo(CpQuery.Kind.QUOTA);
        assertThat(quota.namespace()).isEqualTo("prod");
        assertThat(quota.serviceName()).isEqualTo("*");

        CpQuery acl = CpQueryParser.parse("acl");
        assertThat(acl.kind()).isEqualTo(CpQuery.Kind.ACL);
    }

    @Test
    void parsesProbeQueriesWithDefaultAndExplicitCluster() {
        CpQuery defaultCluster = CpQueryParser.parse("probe/prod/order");
        assertThat(defaultCluster.kind()).isEqualTo(CpQuery.Kind.PROBE);
        assertThat(defaultCluster.namespace()).isEqualTo("prod");
        assertThat(defaultCluster.serviceName()).isEqualTo("order");
        assertThat(defaultCluster.cluster()).isEmpty();

        CpQuery explicitCluster = CpQueryParser.parse("probe/prod/order/gray");
        assertThat(explicitCluster.kind()).isEqualTo(CpQuery.Kind.PROBE);
        assertThat(explicitCluster.cluster()).isEqualTo("gray");
    }

    @Test
    void rejectsMalformedQueriesWithInvalidArgument() {
        String[] invalid = new String[] {null, "", " ", "service", "service/prod", "service//order",
                "service/prod/order/", "service/prod/order/gray/extra", "namespace", "namespace/prod/x",
                "quota/prod", "quota/prod/order/x", "acl/x", "probe", "probe/prod", "probe/prod/order/",
                "probe/prod/order/gray/extra", "unknown/prod/order", " service/prod/order"};
        for (String query : invalid) {
            assertThatThrownBy(() -> CpQueryParser.parse(query))
                    .as("query=%s", query)
                    .isInstanceOf(RegistryException.class)
                    .satisfies(e -> assertThat(((RegistryException) e).code())
                            .isEqualTo(ErrorCode.INVALID_ARGUMENT));
        }
    }
}
