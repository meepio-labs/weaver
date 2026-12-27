package com.meepio.middleware.weaver.cp.service.write;

import com.meepio.middleware.weaver.common.error.ErrorCode;
import com.meepio.middleware.weaver.common.error.RegistryException;
import com.meepio.middleware.weaver.cp.model.command.CpOperation;

/**
 * CP 操作名解析器：把协议层字符串精确解析为 {@link CpOperation}。
 *
 * <p>解析规则：只接受枚举名精确匹配（区分大小写），不接受别名、空白裁剪或序号。
 * 这样协议兼容边界清晰：新增操作类型只能通过新增枚举值并走版本评审，
 * 避免不同实现层对字符串做不同归一化导致幂等哈希/语义分叉。</p>
 *
 * <p>线程安全：无状态工具类。</p>
 */
public final class CpOperationParser {
    private CpOperationParser() {
    }

    /**
     * 解析操作类型。
     *
     * @param operation 操作类型名称，可为 null/空（将按参数非法拒绝）
     * @return 对应的 CP 操作枚举
     * @throws RegistryException 名称为空或不是受支持的枚举名时抛出 {@code INVALID_ARGUMENT}
     */
    public static CpOperation parse(String operation) {
        if (operation == null || operation.isEmpty()) {
            throw new RegistryException(ErrorCode.INVALID_ARGUMENT, "operation must not be empty");
        }
        try {
            return CpOperation.valueOf(operation);
        } catch (IllegalArgumentException e) {
            // 统一转换为权威错误码，不向调用方暴露 JDK 异常文本。
            throw new RegistryException(ErrorCode.INVALID_ARGUMENT,
                    "unsupported CP operation: " + operation);
        }
    }
}
