#!/usr/bin/env bash
# 启动服务消费方 Demo：订阅服务视图、打印快照与实时变更。
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/lib.sh"
run_module_main weaver-demo com.meepio.middleware.weaver.demo.DemoConsumerMain "$@"
