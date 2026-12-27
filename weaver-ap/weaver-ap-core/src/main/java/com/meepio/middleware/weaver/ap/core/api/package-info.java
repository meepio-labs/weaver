/**
 * AP 核心对外 API 包：提供 {@code ApEngine} 门面、会话/注册/远端变更应用入口及其公开结果类型
 * （{@code HelloResult}/{@code HeartbeatResult}/{@code ApplyResult}）。
 *
 * <p>本包是对其他模块暴露的稳定契约；内部状态机与分片实现放在 {@code ap.core.shard} / {@code ap.core.internal}，
 * 外部模块不得直接依赖内部实现包。</p>
 *
 * @since 0.1.0
 */
package com.meepio.middleware.weaver.ap.core.api;
