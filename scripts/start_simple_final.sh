#!/bin/bash

# Quote System 简化启动脚本 - systemd 兼容版本

# 设置错误退出
set -e

# 配置（支持环境变量覆盖以方便隔离测试，默认与生产 systemd 一致）
PROJECT_ROOT="${PROJECT_ROOT:-/home/python/Quote}"
CONDA_BASE="${CONDA_BASE:-/home/python/miniconda3}"
CONDA_ENV="${CONDA_ENV:-Quote}"
CONDA_ENV_PREFIX="$CONDA_BASE/envs/$CONDA_ENV"
PYTHON_BIN="$CONDA_ENV_PREFIX/bin/python"

# 日志函数（简化版本，不依赖date命令）
log_info() {
    echo "[INFO] - $1"
}

log_error() {
    echo "[ERROR] - $1" >&2
}

# 切换到项目目录
cd "$PROJECT_ROOT" || {
    log_error "无法切换到项目目录: $PROJECT_ROOT"
    exit 1
}

log_info "已切换到目录: $(pwd)"

# 优先直启 conda 环境 Python，绕开慢速 conda activate，同时完整保留环境变量与 activate.d 钩子
if [ -x "$PYTHON_BIN" ]; then
    export CONDA_PREFIX="$CONDA_ENV_PREFIX"
    export CONDA_DEFAULT_ENV="$CONDA_ENV"
    export CONDA_SHLVL=1
    export PATH="$CONDA_PREFIX/bin:$PATH"
    if [ -d "$CONDA_PREFIX/etc/conda/activate.d" ]; then
        for hook in "$CONDA_PREFIX/etc/conda/activate.d"/*.sh; do
            if [ -f "$hook" ]; then
                # shellcheck source=/dev/null
                source "$hook"
            fi
        done
    fi
    log_info "Conda 环境已快速激活: $CONDA_DEFAULT_ENV"
elif [ -f "$CONDA_BASE/etc/profile.d/conda.sh" ]; then
    # shellcheck source=/dev/null
    source "$CONDA_BASE/etc/profile.d/conda.sh"
    conda activate "$CONDA_ENV" || {
        log_error "无法激活 conda 环境: $CONDA_ENV"
        exit 1
    }
    PYTHON_BIN="$(command -v python)"
    log_info "Conda 环境已激活: $CONDA_DEFAULT_ENV"
else
    log_error "找不到可用的 conda Python 或初始化脚本"
    exit 1
fi

# 验证 Python
log_info "Python 版本: $("$PYTHON_BIN" --version 2>&1)"

# 启动应用
log_info "启动 Quote System..."
if [ "$#" -gt 0 ]; then
    exec "$PYTHON_BIN" main.py "$@"
else
    exec "$PYTHON_BIN" main.py full
fi