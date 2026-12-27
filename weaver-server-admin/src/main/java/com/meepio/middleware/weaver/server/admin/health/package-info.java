/**
 * 管理面健康检查视图与端口契约：提供 liveness（{@code /healthz}）与 readiness（{@code /readyz}）只读数据模型。
 *
 * <p>本包不依赖 AP/CP 运行时类型；具体组件就绪状态由 {@code weaver-server} 组合根的适配器提供。</p>
 *
 * @since 0.1.0
 */
package com.meepio.middleware.weaver.server.admin.health;
