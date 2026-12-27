#!/usr/bin/env bash
# Weaver Demo 公共脚本函数：定位仓库、构建运行类路径、启动指定主类。
# 依赖：JDK 8+、Maven 3.6+、离线 Maven 仓库（-o 模式）。

if [[ -z "${WEAVER_DEMO_DIR:-}" ]]; then
  WEAVER_DEMO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
fi
WEAVER_REPO_ROOT="$(cd "$WEAVER_DEMO_DIR/.." && pwd)"

# 生成并输出指定模块的运行类路径（含各模块 target/classes 与依赖 jar）。
# 参数：$1 = Maven 模块目录名（例如 weaver-server / weaver-demo）
ensure_classpath() {
  local module="$1"
  local cp_file="$WEAVER_REPO_ROOT/$module/target/runtime-cp.txt"
  if [[ "${WEAVER_DEMO_SKIP_BUILD:-0}" != "1" || ! -f "$cp_file" ]]; then
    # Maven 输出重定向到 stderr，避免污染命令替换捕获的类路径字符串。
    (cd "$WEAVER_REPO_ROOT" && mvn -o -q -pl "$module" -am -DskipTests \
      compile dependency:build-classpath -Dmdep.outputFile=target/runtime-cp.txt 1>&2)
  fi
  printf '%s' "$WEAVER_REPO_ROOT/$module/target/classes:$(cat "$cp_file")"
}

# 构建类路径并 exec 运行指定主类（工作目录切到仓库根，保证 demo 相对路径可用）。
# 参数：$1 = Maven 模块目录名，$2 = 主类全限定名，其余参数透传给主类
run_module_main() {
  local module="$1"
  shift
  local main_class="$1"
  shift
  local cp
  cp="$(ensure_classpath "$module")"
  cd "$WEAVER_REPO_ROOT"
  # 显式 UTF-8 输出，避免在 LANG 未配置的终端中中文日志/提示变成问号。
  exec java -Dfile.encoding=UTF-8 ${JAVA_OPTS:-} -cp "$cp" "$main_class" "$@"
}
