package com.meepio.middleware.weaver.server.admin.http;

import com.meepio.middleware.weaver.common.error.ErrorCode;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

/**
 * 内置管理控制台页面（单页静态 HTML，无外部 CDN/构建依赖）。
 *
 * <p>页面本身不包含任何凭据或业务数据，仅提供浏览器界面；实际 API 调用由浏览器携带用户输入的
 * Bearer Token 访问 {@code /weaver/admin/v1/*}，仍由 {@link AdminDispatcher} 执行鉴权、限流与审计。
 * 支持路径：{@code /}、{@code /index.html}、{@code /weaver/admin/}、{@code /weaver/admin/console}、
 * {@code /weaver/admin/console/}。</p>
 *
 * <p>线程安全：静态资源加载一次后只读共享。</p>
 *
 * @since 0.1.0
 */
final class AdminConsolePage {
    /** 控制台 HTML 资源路径（独立 weaver-console 模块提供的 classpath 资源）。 */
    private static final String RESOURCE = "/console/index.html";
    /** 控制台 HTML 响应 Content-Type。 */
    private static final String CONTENT_TYPE = "text/html; charset=utf-8";
    /** 资源缺失时的兜底页面，避免静态资源打包遗漏导致管理服务器不可用。 */
    private static final byte[] FALLBACK_HTML = ("<!doctype html><html lang=\"zh-CN\"><head><meta charset=\"UTF-8\">"
            + "<title>Weaver 管理控制台</title></head><body><h1>Weaver 管理控制台资源缺失</h1>"
            + "<p>请检查 weaver-server-admin 打包内 " + RESOURCE + " 是否存在。</p></body></html>") 
            .getBytes(StandardCharsets.UTF_8);
    /** 启动时一次性加载的控制台页面字节（不可变共享）。 */
    private static final byte[] HTML = loadHtml();

    /** 工具类禁止实例化。 */
    private AdminConsolePage() {
    }

    /**
     * 判断请求是否为控制台页面请求（仅 GET）。
     *
     * @param request 管理请求视图，不能为空
     * @return true 表示返回静态控制台页面
     */
    static boolean isConsoleRequest(AdminHttpRequest request) {
        if (!"GET".equals(request.method())) {
            return false;
        }
        String path = request.path();
        return "/".equals(path) || "/index.html".equals(path)
                || "/weaver/admin/".equals(path) || "/weaver/admin".equals(path)
                || "/weaver/admin/console".equals(path) || "/weaver/admin/console/".equals(path);
    }

    /**
     * 构造控制台页面原始响应。
     *
     * @param request 管理请求视图，不能为空
     * @return 原始 HTML 响应
     */
    static AdminHttpResponse response(AdminHttpRequest request) {
        return AdminHttpResponse.raw(request.requestId(), ErrorCode.OK, CONTENT_TYPE, HTML);
    }

    /** 从 classpath 读取 HTML 资源；读取失败时回退兜底页面，保证管理进程仍可启动。 */
    private static byte[] loadHtml() {
        InputStream input = AdminConsolePage.class.getResourceAsStream(RESOURCE);
        if (input == null) {
            return FALLBACK_HTML.clone();
        }
        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream(8192);
            byte[] buffer = new byte[4096];
            int read;
            while ((read = input.read(buffer)) != -1) {
                out.write(buffer, 0, read);
            }
            return out.toByteArray();
        } catch (IOException e) {
            return FALLBACK_HTML.clone();
        } finally {
            try {
                input.close();
            } catch (IOException ignored) {
                // 读取结束关闭失败不影响页面内容。
            }
        }
    }
}
