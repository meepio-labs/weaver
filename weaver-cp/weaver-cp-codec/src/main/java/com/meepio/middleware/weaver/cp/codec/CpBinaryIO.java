package com.meepio.middleware.weaver.cp.codec;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.TreeMap;

/**
 * CP 确定性二进制编解码底层工具。
 *
 * <p>设计约束：</p>
 * <ul>
 *   <li>所有字段按固定顺序写入，不依赖任何序列化框架的反射或字段发现顺序；</li>
 *   <li>字符串统一使用 {@code int 长度 + UTF-8 字节}，空值编码为长度 {@code -1}；</li>
 *   <li>Map 统一按 key 自然序（String 字典序）写出，读取时拒绝重复 key，
 *       保证相同业务内容在不同节点、不同 JVM 上得到完全一致的字节序列；</li>
 *   <li>读取时对所有长度字段做上界校验，防止损坏或恶意日志条目导致超大内存分配；</li>
 *   <li>解码结束后要求缓冲区无剩余字节，避免静默忽略尾部脏数据。</li>
 * </ul>
 *
 * <p>无状态工具类，线程安全。位于轻量 {@code weaver-cp-codec} 模块，供服务端与客户端 SDK 复用，
 * 避免客户端为了构造 CP 写载荷引入 JRaft/Netty 等重型依赖。</p>
 */
public final class CpBinaryIO {
    /** 单个字符串允许的最大 UTF-8 字节数（1 MiB），超过视为损坏/非法输入。 */
    public static final int MAX_STRING_BYTES = 1024 * 1024;
    /** 单个字节数组字段允许的最大长度（16 MiB）。 */
    public static final int MAX_BYTES = 16 * 1024 * 1024;
    /** Map 字段允许的最大条目数，避免异常输入导致超大拷贝。 */
    public static final int MAX_MAP_ENTRIES = 100_000;

    private CpBinaryIO() {
    }

    /** 编码写出回调：实现方按固定顺序向数据流写入字段。 */
    public interface Writer {
        /**
         * 写出全部字段。
         *
         * @param out 数据输出流
         * @throws IOException 底层写入异常
         */
        void write(DataOutputStream out) throws IOException;
    }

    /** 解码读取回调：实现方按固定顺序从数据流读取字段。 */
    public interface Reader<T> {
        /**
         * 读取全部字段并还原对象。
         *
         * @param in 数据输入流
         * @return 还原对象
         * @throws IOException 底层读取异常
         */
        T read(DataInputStream in) throws IOException;
    }

    /**
     * 执行一次确定性编码。
     *
     * @param writer 字段写出回调
     * @return 编码后的字节数组
     */
    public static byte[] encode(Writer writer) {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream(64);
        DataOutputStream out = new DataOutputStream(buffer);
        try {
            writer.write(out);
            out.flush();
        } catch (IOException e) {
            // 内存流写入不应失败；出现即属于运行环境异常。
            throw new IllegalStateException("unexpected CP binary encode failure", e);
        }
        return buffer.toByteArray();
    }

    /**
     * 执行一次严格解码：损坏输入、长度越界、尾部多余字节统一抛 {@link IllegalArgumentException}。
     *
     * @param bytes  待解码字节
     * @param reader 字段读取回调
     * @param <T>    还原类型
     * @return 还原对象
     */
    public static <T> T decode(byte[] bytes, Reader<T> reader) {
        if (bytes == null) {
            throw new IllegalArgumentException("bytes must not be null");
        }
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
        try {
            T value = reader.read(in);
            if (in.read() != -1) {
                throw new IllegalArgumentException("trailing bytes after CP payload");
            }
            return value;
        } catch (IOException e) {
            throw new IllegalArgumentException("corrupt CP binary payload", e);
        }
    }

    /** 写入可空字符串：null 写 -1，否则写长度与 UTF-8 字节。 */
    public static void writeString(DataOutputStream out, String value) throws IOException {
        if (value == null) {
            out.writeInt(-1);
            return;
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > MAX_STRING_BYTES) {
            throw new IllegalArgumentException("string too large: " + bytes.length);
        }
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    /** 读取可空字符串并校验长度上界。 */
    public static String readString(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length == -1) {
            return null;
        }
        if (length < 0 || length > MAX_STRING_BYTES) {
            throw new IllegalArgumentException("invalid string length: " + length);
        }
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /** 写入非空字符串（null 视为非法，提前拦截）。 */
    public static void writeRequiredString(DataOutputStream out, String value, String field) throws IOException {
        if (value == null) {
            throw new IllegalArgumentException(field + " must not be null");
        }
        writeString(out, value);
    }

    /** 读取必需的非空字符串（null 视为损坏输入）。 */
    public static String readRequiredString(DataInputStream in, String field) throws IOException {
        String value = readString(in);
        if (value == null) {
            throw new IllegalArgumentException(field + " must not be null");
        }
        return value;
    }

    /** 写入字节数组：写长度 + 原始字节，长度超过上界直接拒绝。 */
    public static void writeBytes(DataOutputStream out, byte[] value, int maxBytes) throws IOException {
        if (value == null) {
            throw new IllegalArgumentException("bytes must not be null");
        }
        if (value.length > maxBytes) {
            throw new IllegalArgumentException("bytes too large: " + value.length);
        }
        out.writeInt(value.length);
        out.write(value);
    }

    /** 读取字节数组并校验长度上界。 */
    public static byte[] readBytes(DataInputStream in, int maxBytes) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > maxBytes) {
            throw new IllegalArgumentException("invalid bytes length: " + length);
        }
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return bytes;
    }

    /** 写入有序字符串 Map：条目数 + 按 key 升序逐个写出 key/value。 */
    public static void writeStringMap(DataOutputStream out, Map<String, String> map) throws IOException {
        if (map == null) {
            out.writeInt(0);
            return;
        }
        if (map.size() > MAX_MAP_ENTRIES) {
            throw new IllegalArgumentException("map too large: " + map.size());
        }
        TreeMap<String, String> sorted = new TreeMap<String, String>(map);
        out.writeInt(sorted.size());
        for (Map.Entry<String, String> entry : sorted.entrySet()) {
            writeRequiredString(out, entry.getKey(), "map key");
            writeString(out, entry.getValue());
        }
    }

    /** 读取字符串 Map，校验条目数与重复 key，返回按 key 排序的 TreeMap。 */
    public static Map<String, String> readStringMap(DataInputStream in) throws IOException {
        int size = in.readInt();
        if (size < 0 || size > MAX_MAP_ENTRIES) {
            throw new IllegalArgumentException("invalid map size: " + size);
        }
        TreeMap<String, String> result = new TreeMap<String, String>();
        for (int i = 0; i < size; i++) {
            String key = readRequiredString(in, "map key");
            String value = readString(in);
            if (result.containsKey(key)) {
                throw new IllegalArgumentException("duplicate map key: " + key);
            }
            result.put(key, value == null ? "" : value);
        }
        return result;
    }

    /** 写入操作类型序号（枚举名称由上层映射，此处只写稳定序号）。 */
    public static void writeInt(DataOutputStream out, int value) throws IOException {
        out.writeInt(value);
    }

    /** 读取整数。 */
    public static int readInt(DataInputStream in) throws IOException {
        return in.readInt();
    }

    /** 写入长整数。 */
    public static void writeLong(DataOutputStream out, long value) throws IOException {
        out.writeLong(value);
    }

    /** 读取长整数。 */
    public static long readLong(DataInputStream in) throws IOException {
        return in.readLong();
    }
}
