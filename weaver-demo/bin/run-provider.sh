#!/usr/bin/env bash
# 启动服务提供方 Demo：注册实例、依赖 SDK 心跳续租、退出时注销。
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"
run_module_main weaver-demo com.meepio.middleware.weaver.demo.DemoProviderMain "$@"
