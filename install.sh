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

    install_dir="${1:-${FQDB_INSTALL_DIR:-$HOME/.fqdb}}"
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

    if [[ ! -e "$source_dir" ]]; then
        work_dir="$(mktemp -d "$install_dir/.install.XXXXXX")"
        curl -fsSL 'https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/v0.2.0rc1/compose.yaml' \
            -o "$work_dir/compose.yaml"
        mkdir -p -- "$source_dir"
        mv -- "$work_dir/compose.yaml" "$source_dir/compose.yaml"
    fi
    if [[ ! -f "$source_dir/compose.yaml" ]]; then
        printf '安装目录缺少 Compose 配置。请检查 %s。\n' "$source_dir" >&2
        return 1
    fi

    project_name="${COMPOSE_PROJECT_NAME:-fqdb-docker}"
    compose=(docker compose -p "$project_name")
    if [[ -f "$install_dir/.env" ]]; then
        compose+=(--env-file "$install_dir/.env")
    fi
    compose+=(-f "$source_dir/compose.yaml")
    "${compose[@]}" up -d --pull missing --no-build --wait
    printf 'FreeQuantDB 已启动。请打开下方的管理地址。\n'
    "${compose[@]}" exec -T fqdb fqdb gateway --url-only </dev/null
}

{
    main "$@"
}
