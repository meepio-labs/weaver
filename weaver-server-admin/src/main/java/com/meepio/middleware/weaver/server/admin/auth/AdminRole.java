package com.meepio.middleware.weaver.server.admin.auth;

/**
 * 管理平面角色（设计 §12.4 权限与安全）。
 *
 * <p>角色是层级包含关系：{@link #ADMIN} ⊃ {@link #OPERATOR} ⊃ {@link #VIEWER}。后端统一按
 * {@link #atLeast(AdminRole)} 校验接口所需最低角色，前端隐藏按钮不作为安全边界。</p>
 */
public enum AdminRole {
    /** 只读观察者：允许所有只读查询与审计查看。 */
    VIEWER(0),
    /** 运维操作员：允许普通 CP 受控写与受控维护动作。 */
    OPERATOR(1),
    /** 管理员：允许 ACL / 配额 / 命名空间等高危配置写。 */
    ADMIN(2);

    /** 角色层级权重，数值越大权限越高。 */
    private final int level;

    AdminRole(int level) {
        this.level = level;
    }

    /** @return 角色层级权重 */
    public int level() {
        return level;
    }

    /**
     * 判断当前角色是否满足接口所需最低角色。
     *
     * @param required 接口要求的最低角色，不能为空
     * @return true 表示当前角色权限不低于 required
     */
    public boolean atLeast(AdminRole required) {
        return required != null && this.level >= required.level;
    }

    /**
     * 解析角色名称（大小写不敏感）。
     *
     * @param name 角色名，可能为空
     * @return 对应角色；无法解析时返回 null（由调用方转成配置错误）
     */
    public static AdminRole parse(String name) {
        if (name == null) {
            return null;
        }
        for (AdminRole role : values()) {
            if (role.name().equalsIgnoreCase(name.trim())) {
                return role;
            }
        }
        return null;
    }
}

