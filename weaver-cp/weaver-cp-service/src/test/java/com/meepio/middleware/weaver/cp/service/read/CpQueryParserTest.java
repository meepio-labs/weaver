package com.meepio.middleware.weaver.cp.service.read;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link CpQueryParser} 语法解析与非法输入覆盖测试（group 必填，cluster 不再参与服务查询）。 */
class CpQueryParserTest {
    @Test
    void parsesServiceQueryWithRequiredGroup() {
        CpQuery query = CpQueryParser.parse("service/prod/order/canary");
        assertThat(query.kind()).isEqualTo(CpQuery.Kind.SERVICE);
        assertThat(query.namespace()).isEqualTo("prod");
        assertThat(query.serviceName()).isEqualTo("order");
        assertThat(query.group()).isEqualTo("canary");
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
    void parsesProbeQueryWithRequiredGroup() {
        CpQuery query = CpQueryParser.parse("probe/prod/order/canary");
        assertThat(query.kind()).isEqualTo(CpQuery.Kind.PROBE);
        assertThat(query.namespace()).isEqualTo("prod");
        assertThat(query.serviceName()).isEqualTo("order");
        assertThat(query.group()).isEqualTo("canary");
    }

    @Test
    void rejectsMalformedQueriesWithInvalidArgument() {
        String[] invalid = new String[] {null, "", " ", "service", "service/prod", "service/prod/order",
                "service/prod/order/canary/gray", "service/prod/order/canary/gray/extra",
                "service//order/canary", "service/prod/order/canary/",
                "namespace", "namespace/prod/x", "quota/prod", "quota/prod/order/x", "acl/x", "probe",
                "probe/prod", "probe/prod/order", "probe/prod/order/canary/gray",
                "probe/prod/order/canary/gray/extra", "probe/prod/order/canary/",
                "unknown/prod/order", " service/prod/order/canary"};
        for (String query : invalid) {
            assertThatThrownBy(() -> CpQueryParser.parse(query))
                    .as("query=%s", query)
                    .isInstanceOf(RegistryException.class)
                    .satisfies(e -> assertThat(((RegistryException) e).code())
                            .isEqualTo(ErrorCode.INVALID_ARGUMENT));
        }
    }
}
