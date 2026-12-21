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
    version="0.2.5"
    published_image="ghcr.io/factormatrix/freequantdb:$version"
    compose_sha256="1f395b0ca1d3ebb8686298897d76fe61d2621df99e8fd4f7bcd4de94543fdb76"
    release_url="https://github.com/FactorMatrix/FreeQuantDB/releases/download/v$version"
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
        curl -fsSL "https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB/v$version/compose.yaml" \
            -o "$work_dir/compose.yaml"
        if command -v sha256sum >/dev/null; then
            printf '%s  %s\n' "$compose_sha256" "$work_dir/compose.yaml" | sha256sum -c -
        else
            printf '%s  %s\n' "$compose_sha256" "$work_dir/compose.yaml" | shasum -a 256 -c -
        fi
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
    # Respect a custom image in the installation environment or its .env.
    if [[ ! -f "$install_dir/.env" ]] || ! grep -Eq '^[[:space:]]*(export[[:space:]]+)?FQDB_IMAGE[[:space:]]*=' "$install_dir/.env"; then
        export FQDB_IMAGE="${FQDB_IMAGE:-$published_image}"
    fi
    compose+=(-f "$source_dir/compose.yaml")
    if [[ "$("${compose[@]}" config --images fqdb)" == "$published_image" ]]; then
        if ! docker image inspect "$published_image" >/dev/null 2>&1 && ! docker pull "$published_image"; then
            case "$(docker info --format '{{.OSType}}/{{.Architecture}}')" in
                linux/x86_64|linux/amd64) arch=amd64 ;;
                linux/aarch64|linux/arm64) arch=arm64 ;;
                *) printf '%s\n' '本版本提供 Linux amd64 和 arm64 镜像。' >&2; return 1 ;;
            esac
            if [[ -z "$work_dir" ]]; then
                work_dir="$(mktemp -d "$install_dir/.install.XXXXXX")"
            fi
            archive="fqdb-$version-linux-$arch.tar.gz"
            curl -fL --retry 2 "$release_url/$archive" -o "$work_dir/$archive"
            curl -fsSL --retry 2 "$release_url/$archive.sha256" -o "$work_dir/$archive.sha256"
            (
                cd "$work_dir"
                read -r checksum file < "$archive.sha256"
                [[ "$checksum" =~ ^[a-f0-9]{64}$ && "$file" == "$archive" ]]
                if command -v sha256sum >/dev/null; then
                    sha256sum -c "$archive.sha256"
                else
                    shasum -a 256 -c "$archive.sha256"
                fi
                docker load --input "$archive"
            )
            [[ "$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$published_image")" == "linux/$arch" ]]
        fi
        "${compose[@]}" up -d --pull never --no-build --wait
    else
        "${compose[@]}" up -d --no-build --wait
    fi
    printf 'FreeQuantDB 已启动。请打开下方的管理地址。\n'
    "${compose[@]}" exec -T fqdb fqdb gateway --url-only </dev/null
}

{
    main "$@"
}
