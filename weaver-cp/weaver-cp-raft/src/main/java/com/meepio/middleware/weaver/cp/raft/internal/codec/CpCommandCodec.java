package com.meepio.middleware.weaver.cp.raft.internal.codec;

import com.meepio.middleware.weaver.cp.codec.CpBinaryIO;
import com.meepio.middleware.weaver.cp.codec.CpPayloadCodec;

import com.meepio.middleware.weaver.cp.model.command.CpCommand;
import com.meepio.middleware.weaver.cp.model.command.CpOperation;
import com.meepio.middleware.weaver.cp.model.command.payload.CpWritePayload;
import com.meepio.middleware.weaver.foundation.serialize.StableSerializer;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/**
 * CP 写命令（{@link CpCommand}）的确定性二进制编解码与请求摘要工具。
 *
 * <p>日志条目布局（大端、固定顺序）：</p>
 * <pre>
 * int    magic        = 0x57565043 ("WVPC")
 * byte   version      = 1
 * int    operation    = CpOperation.ordinal()
 * string principal
 * string idempotencyKey
 * string requestHash
 * long   proposedAtMs
 * bytes  payload
 * </pre>
 *
 * <p>该格式用于 JRaft 日志条目的任务载荷：Leader 编码一次，Follower 原样复制字节，
 * 状态机 apply 时解码。任何副本解码出的字段完全一致，保证确定性。</p>
 */
public final class CpCommandCodec {
    /** 命令编码魔数，用于快速识别损坏/非命令字节。 */
    private static final int MAGIC = 0x57565043;
    /** 当前编码版本号；字段布局变更时必须递增并保留旧版本解码能力。 */
    private static final byte VERSION = 1;

    private CpCommandCodec() {
    }

    /**
     * 编码 CP 命令为确定性字节。
     *
     * @param command 命令，不能为空
     * @return 确定性编码字节
     */
    public static byte[] encode(CpCommand command) {
        if (command == null) {
            throw new IllegalArgumentException("command must not be null");
        }
        return CpBinaryIO.encode(out -> {
            out.writeInt(MAGIC);
            out.writeByte(VERSION);
            out.writeInt(command.operation().ordinal());
            CpBinaryIO.writeRequiredString(out, command.principal(), "principal");
            CpBinaryIO.writeRequiredString(out, command.idempotencyKey(), "idempotencyKey");
            CpBinaryIO.writeRequiredString(out, command.requestHash(), "requestHash");
            out.writeLong(command.proposedAtMs());
            CpBinaryIO.writeBytes(out, command.payload(), CpBinaryIO.MAX_BYTES);
        });
    }

    /**
     * 解码 CP 命令；魔数/版本/字段损坏统一抛出 {@link IllegalArgumentException}。
     *
     * @param bytes 编码字节，不能为空
     * @return 还原后的命令
     */
    public static CpCommand decode(byte[] bytes) {
        return CpBinaryIO.decode(bytes, in -> {
            int magic = in.readInt();
            if (magic != MAGIC) {
                throw new IllegalArgumentException("invalid CP command magic: " + magic);
            }
            byte version = in.readByte();
            if (version != VERSION) {
                throw new IllegalArgumentException("unsupported CP command version: " + version);
            }
            int operationOrdinal = in.readInt();
            CpOperation[] operations = CpOperation.values();
            if (operationOrdinal < 0 || operationOrdinal >= operations.length) {
                throw new IllegalArgumentException("invalid CP operation ordinal: " + operationOrdinal);
            }
            String principal = CpBinaryIO.readRequiredString(in, "principal");
            String idempotencyKey = CpBinaryIO.readRequiredString(in, "idempotencyKey");
            String requestHash = CpBinaryIO.readRequiredString(in, "requestHash");
            long proposedAtMs = in.readLong();
            byte[] payload = CpBinaryIO.readBytes(in, CpBinaryIO.MAX_BYTES);
            return CpCommand.of(operations[operationOrdinal], principal, idempotencyKey, requestHash,
                    proposedAtMs, payload);
        });
    }

    /**
     * 计算请求摘要：{@code SHA-256(operation.ordinal 大端 4 字节 || payload)}。
     *
     * <p>同一操作 + 相同确定性载荷必须得到同一摘要；操作类型不同但载荷字节相同也会因
     * operation 前缀不同而得到不同摘要，避免跨操作误判为同一幂等请求。</p>
     *
     * @param operation 操作类型，不能为空
     * @param payload   载荷确定性字节，不能为空（可为空数组）
     * @return 64 位小写十六进制 SHA-256 摘要
     */
    public static String requestHash(CpOperation operation, byte[] payload) {
        if (operation == null) {
            throw new IllegalArgumentException("operation must not be null");
        }
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        try {
            ByteArrayOutputStream buffer = new ByteArrayOutputStream(4 + payload.length);
            DataOutputStream out = new DataOutputStream(buffer);
            out.writeInt(operation.ordinal());
            out.write(payload);
            out.flush();
            return StableSerializer.sha256Hex(buffer.toByteArray());
        } catch (IOException e) {
            // 内存流写入不应失败；出现即属于运行环境异常。
            throw new IllegalStateException("unexpected request hash failure", e);
        }
    }

    /**
     * 便捷构造命令：自动编码载荷并计算 {@code requestHash}。
     *
     * @param principal      主体标识，非空
     * @param idempotencyKey 幂等键，可为 null/空串（不启用幂等）
     * @param proposedAtMs   提交时间（毫秒），由调用方（Leader）生成
     * @param payload        写载荷，不能为空
     * @return 构造完成的 CP 命令
     */
    public static CpCommand createCommand(String principal, String idempotencyKey, long proposedAtMs,
                                          CpWritePayload payload) {
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        byte[] encoded = CpPayloadCodec.encode(payload);
        String hash = requestHash(payload.operation(), encoded);
        return CpCommand.of(payload.operation(), principal, idempotencyKey, hash, proposedAtMs, encoded);
    }
}
