package com.meepio.middleware.weaver.foundation.serialize;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.MessageLite;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Objects;

/**
 * protobuf 消息的确定性序列化与摘要唯一入口。
 *
 * <p>背景：protobuf {@code toByteArray()} 对 map 字段、未知字段的编码顺序不保证跨节点一致，
 * 直接取摘要会导致相同语义的消息得到不同 hash，进而触发无意义的摘要不一致与快照对齐。
 * 本类启用 {@code useDeterministicSerialization()}，保证字段顺序与 map 排序稳定，
 * 所有服务摘要、{@code viewDigest}、幂等 {@code requestHash} 路径都必须经由此类，
 * 禁止在业务代码自行 {@code toByteArray()} 后哈希。</p>
 *
 * <p>无状态工具类，线程安全。</p>
 */
public final class StableSerializer {
    private StableSerializer() {
    }

    /**
     * 以确定性方式把 protobuf 消息序列化为字节数组。
     *
     * @param message 待序列化消息，不能为空
     * @return 确定性编码后的字节
     * @throws IllegalStateException 写入过程中出现本不应发生的 IOException
     */
    public static byte[] serialize(MessageLite message) {
        Objects.requireNonNull(message, "message");
        // 预分配精确大小，避免扩容；checkNoSpaceLeft 校验实际写入量与预估值一致。
        byte[] bytes = new byte[message.getSerializedSize()];
        CodedOutputStream out = CodedOutputStream.newInstance(bytes);
        // 关键：开启确定性序列化（map 字段按 key 排序、未知字段按序号排序）。
        out.useDeterministicSerialization();
        try {
            message.writeTo(out);
            out.checkNoSpaceLeft();
        } catch (IOException e) {
            throw new IllegalStateException("unexpected serialization failure", e);
        }
        return bytes;
    }

    /**
     * 对 protobuf 消息的确定性序列化结果计算 SHA-256 十六进制摘要。
     *
     * @param message 待计算消息，不能为空
     * @return 64 位小写十六进制字符串
     */
    public static String sha256Hex(MessageLite message) {
        return sha256Hex(serialize(message));
    }

    /**
     * 对原始字节计算 SHA-256 十六进制摘要。
     *
     * @param bytes 待计算字节，不能为空
     * @return 64 位小写十六进制字符串
     *
     * <p>局部流程：获取 SHA-256 实例 -> digest -> 每个字节拆高/低 4 位转小写 hex。</p>
     */
    public static String sha256Hex(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(bytes);
            // 输出长度固定为 2 * hash.length；逐字节拆半字节转 16 进制字符。
            StringBuilder sb = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                sb.append(Character.forDigit((b >>> 4) & 0xF, 16));
                sb.append(Character.forDigit(b & 0xF, 16));
            }
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            // 标准 JVM 必须提供 SHA-256；缺失属于运行环境错误，直接抛出不捕获。
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }
}
