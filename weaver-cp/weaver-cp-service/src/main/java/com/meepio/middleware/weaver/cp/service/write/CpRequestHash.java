package com.meepio.middleware.weaver.cp.service.write;

import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.foundation.serialize.StableSerializer;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * CP 写请求摘要计算器：幂等冲突判定的唯一哈希口径。
 *
 * <p>摘要输入定义（必须与客户端/协议文档逐字节一致）：</p>
 * <pre>
 * SHA-256( UTF8(operation.name()) || 0x00 || canonicalPayload )
 * </pre>
 * <ul>
 *   <li>{@code 0x00} 是操作名与载荷之间的单字节分隔符，避免不同操作 + 载荷拼接歧义；</li>
 *   <li>{@code canonicalPayload} 必须是 {@code CpPayloadCodec.encode} 的规范编码结果，
 *       调用方需先完成规范编码校验，禁止直接对原始入参字节计算；</li>
 *   <li>使用 {@link StableSerializer#sha256Hex(byte[])} 输出 64 位小写十六进制字符串。</li>
 * </ul>
 *
 * <p>线程安全：无状态工具类。</p>
 */
public final class CpRequestHash {
    private CpRequestHash() {
    }

    /**
     * 计算 CP 写请求摘要。
     *
     * @param operation        操作类型，不能为空
     * @param canonicalPayload 规范编码后的载荷字节，不能为空（可为空数组）
     * @return 64 位小写十六进制 SHA-256 摘要
     */
    public static String compute(CpOperation operation, byte[] canonicalPayload) {
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(canonicalPayload, "canonicalPayload");
        // 局部流程：UTF-8 编码操作名 -> 拼接单字节 0 分隔符与规范载荷 -> SHA-256 十六进制。
        byte[] opBytes = operation.name().getBytes(StandardCharsets.UTF_8);
        byte[] input = new byte[opBytes.length + 1 + canonicalPayload.length];
        System.arraycopy(opBytes, 0, input, 0, opBytes.length);
        input[opBytes.length] = 0;
        System.arraycopy(canonicalPayload, 0, input, opBytes.length + 1, canonicalPayload.length);
        return StableSerializer.sha256Hex(input);
    }
}
