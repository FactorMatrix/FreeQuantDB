#!/usr/bin/env bash
set -euo pipefail

main() {
    if (( $# > 1 )) || [[ ${1:-} == -* ]]; then
        printf '%s\n' '用法：bash install.sh [安装目录]' >&2
        return 2
    fi
    if ! docker compose version >/dev/null 2>&1; then
        printf '%s\n' '请先安装 Docker 和 Docker Compose。' >&2
        return 1
    fi
    if ! docker info >/dev/null 2>&1; then
        printf '%s\n' '无法连接 Docker，请启动 Docker 并确认当前用户可以使用它。' >&2
        return 1
    fi

    install_dir="${1:-${FQDB_INSTALL_DIR:-${XDG_DATA_HOME:-$HOME/.local/share}/freequantdb}}"
    mkdir -p -- "$install_dir"
    cd -- "$install_dir"
    install_dir="$(pwd -P)"
    source_dir="$install_dir/source"
    lock_dir="$install_dir/.install-lock"
    work_dir=""
    if ! mkdir -- "$lock_dir"; then
        printf '安装目录已锁定。若上次安装被强制中断，可移除空目录 %s 后重试。\n' "$lock_dir" >&2
        return 1
    fi
    trap '
        if [[ -n "$work_dir" ]]; then
            rm -rf -- "$work_dir"
        fi
        rmdir -- "$lock_dir"
    ' EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM

    checkout="$source_dir"
    if [[ ! -e "$source_dir" ]]; then
        work_dir="$(mktemp -d "$install_dir/.install.XXXXXX")"
        archive_url="https://github.com/FactorMatrix/FreeQuantDB/archive/refs/heads/main.tar.gz"
        curl -fsSL "$archive_url" -o "$work_dir/source.tar.gz"
        tar -xzf "$work_dir/source.tar.gz" -C "$work_dir"
        checkout="$work_dir/FreeQuantDB-main"
    fi
    if [[ ! -f "$checkout/compose.yaml" || ! -f "$checkout/Dockerfile" ]]; then
        printf '项目文件缺少 Compose 配置或 Dockerfile。请检查 %s。\n' "$source_dir" >&2
        return 1
    fi
    if [[ "$checkout" != "$source_dir" ]]; then
        mv -- "$checkout" "$source_dir"
    fi

    project_name="${COMPOSE_PROJECT_NAME:-fqdb-docker}"
    export FQDB_IMAGE="${FQDB_IMAGE:-$project_name:local}"
    compose=(docker compose -p "$project_name")
    if [[ -f "$install_dir/.env" ]]; then
        compose+=(--env-file "$install_dir/.env")
    fi
    compose+=(-f "$source_dir/compose.yaml")
    "${compose[@]}" up -d --build --wait
    printf 'FreeQuantDB 已启动。请打开下方的管理地址。\n'
    "${compose[@]}" exec -T fqdb fqdb gateway --url-only </dev/null
}

{
    main "$@"
}
