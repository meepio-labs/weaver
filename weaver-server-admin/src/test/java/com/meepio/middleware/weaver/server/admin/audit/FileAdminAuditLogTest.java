package com.meepio.middleware.weaver.server.admin.audit;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link FileAdminAuditLog} 单测：验证内存索引、关闭时排空队列落盘、JSON Lines 格式与幂等关闭。
 */
class FileAdminAuditLogTest {
    /** JSON 解析器。 */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** 追加记录后可查询内存索引；close 排空队列写入 JSON Lines 文件，字段完整且不含敏感键。 */
    @Test
    void persistsJsonLinesAndServesLatestFromMemory(@TempDir Path tempDir) throws Exception {
        Path file = tempDir.resolve("nested/dir/audit.jsonl");
        FileAdminAuditLog log = new FileAdminAuditLog(file, 10);
        log.append(record(1L, 1_000L, "r1", "ops", "OPERATOR", "sync.digest-check",
                "POST", "/weaver/admin/v1/sync/digest-check", "ns/orders/default", "repair", true,
                AdminAuditRecord.Outcome.SUCCESS, "OK", "accepted", 3L));
        log.append(record(2L, 2_000L, "r2", "-", "-", "authenticate",
                "GET", "/weaver/admin/v1/services", "", "", false,
                AdminAuditRecord.Outcome.DENIED, "UNAUTHENTICATED", "authentication required", 0L));
        log.append(record(3L, 3_000L, "r3", "ops", "OPERATOR", "cp.write",
                "POST", "/weaver/admin/v1/cp/write", "ns/orders/default", "update policy", true,
                AdminAuditRecord.Outcome.FAILURE, "NOT_LEADER", "not leader", 7L));

        // 内存索引按时间倒序返回最近记录，limit 生效。
        List<AdminAuditRecord> latest = log.latest(2);
        assertThat(latest).extracting(AdminAuditRecord::requestId).containsExactly("r3", "r2");

        log.close();
        log.close(); // 幂等
        assertThat(log.isWriterAlive()).isFalse();

        assertThat(Files.exists(file)).isTrue();
        List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
        assertThat(lines).hasSize(3);
        JsonNode first = MAPPER.readTree(lines.get(0));
        assertThat(first.path("sequence").asLong()).isEqualTo(1L);
        assertThat(first.path("timestampMs").asLong()).isEqualTo(1_000L);
        assertThat(first.path("requestId").asText()).isEqualTo("r1");
        assertThat(first.path("principalId").asText()).isEqualTo("ops");
        assertThat(first.path("role").asText()).isEqualTo("OPERATOR");
        assertThat(first.path("action").asText()).isEqualTo("sync.digest-check");
        assertThat(first.path("httpMethod").asText()).isEqualTo("POST");
        assertThat(first.path("path").asText()).isEqualTo("/weaver/admin/v1/sync/digest-check");
        assertThat(first.path("target").asText()).isEqualTo("ns/orders/default");
        assertThat(first.path("reason").asText()).isEqualTo("repair");
        assertThat(first.path("confirm").asBoolean()).isTrue();
        assertThat(first.path("outcome").asText()).isEqualTo("SUCCESS");
        assertThat(first.path("errorCode").asText()).isEqualTo("OK");
        assertThat(first.path("message").asText()).isEqualTo("accepted");
        assertThat(first.path("durationMs").asLong()).isEqualTo(3L);
        JsonNode third = MAPPER.readTree(lines.get(2));
        assertThat(third.path("outcome").asText()).isEqualTo("FAILURE");
        assertThat(third.path("errorCode").asText()).isEqualTo("NOT_LEADER");
        assertThat(lines.get(0)).doesNotContain("token").doesNotContain("Authorization");
        assertThat(log.droppedRecords()).isEqualTo(0L);
        assertThat(log.writeFailures()).isEqualTo(0L);
    }

    /** 构造一条测试审计记录。 */
    private static AdminAuditRecord record(long seq, long timestampMs, String requestId, String principalId,
                                           String role, String action, String method, String path, String target,
                                           String reason, boolean confirm, AdminAuditRecord.Outcome outcome,
                                           String errorCode, String message, long durationMs) {
        return new AdminAuditRecord(seq, timestampMs, requestId, principalId, role, action, method, path, target,
                reason, confirm, outcome, errorCode, message, durationMs);
    }
}
