#!/usr/bin/env bash
set -euo pipefail

main() {
    install_dir=""
    requested_version=""
    check_only=0
    version="0.2.9"
    default_version="$version"
    compose_sha256="ae5bf5899a79ef07cac7ee61b27fb4500252a5d2f9283d3856d004205023d6b0"

    while (( $# > 0 )); do
        case "$1" in
            --check)
                check_only=1
                shift
                ;;
            --version)
                if (( $# < 2 )); then
                    printf '%s\n' '用法：bash install.sh [--check] [--version X.Y.Z] [安装目录]' >&2
                    return 2
                fi
                requested_version="${2#v}"
                shift 2
                ;;
            --help|-h)
                printf '%s\n' '用法：bash install.sh [--check] [--version X.Y.Z] [安装目录]'
                return 0
                ;;
            -*)
                printf '未知参数：%s\n' "$1" >&2
                return 2
                ;;
            *)
                if [[ -n "$install_dir" ]]; then
                    printf '%s\n' '用法：bash install.sh [--check] [--version X.Y.Z] [安装目录]' >&2
                    return 2
                fi
                install_dir="$1"
                shift
                ;;
        esac
    done

    if [[ -n "$requested_version" ]] && ! [[ "$requested_version" =~ ^[0-9]+\.[0-9]+\.[0-9]+([.-]?[a-zA-Z0-9.-]+)?$ ]]; then
        printf '无效版本号：%s\n' "$requested_version" >&2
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

    install_dir="${install_dir:-${FQDB_INSTALL_DIR:-$HOME/.fqdb}}"
    mkdir -p -- "$install_dir"
    cd -- "$install_dir"
    install_dir="$(pwd -P)"
    source_dir="$install_dir/source"
    version="${requested_version:-$default_version}"
    api_base="${FQDB_RELEASE_API_BASE:-https://api.github.com/repos/FactorMatrix/FreeQuantDB}"
    raw_base="${FQDB_RAW_BASE:-https://raw.githubusercontent.com/FactorMatrix/FreeQuantDB}"
    release_base="${FQDB_RELEASE_DOWNLOAD_BASE:-https://github.com/FactorMatrix/FreeQuantDB/releases/download}"

    verify_sha256() {
        local expected="$1"
        local file="$2"
        if command -v sha256sum >/dev/null; then
            printf '%s  %s\n' "$expected" "$file" | sha256sum -c -
        else
            printf '%s  %s\n' "$expected" "$file" | shasum -a 256 -c -
        fi
    }

    if (( check_only )); then
        latest_json="$(curl -fsSL -H 'Accept: application/vnd.github+json' "$api_base/releases/latest")"
        latest_tag="$(printf '%s' "$latest_json" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("tag_name",""))')"
        current_img=""
        if [[ -f "$source_dir/compose.yaml" ]]; then
            project_name="${COMPOSE_PROJECT_NAME:-fqdb-docker}"
            current_img="$(docker compose -p "$project_name" -f "$source_dir/compose.yaml" config --images fqdb 2>/dev/null || true)"
        fi
        printf '当前配置：%s\n最新版本：%s\n' "${current_img:-未安装}" "${latest_tag:-未知}"
        return 0
    fi

    published_image="ghcr.io/factormatrix/freequantdb:$version"
    release_url="$release_base/v$version"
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

    work_dir="$(mktemp -d "$install_dir/.install.XXXXXX")"
    is_upgrade=0
    prev_image=""
    prev_compose=""
    project_name="${COMPOSE_PROJECT_NAME:-fqdb-docker}"

    if [[ -f "$source_dir/compose.yaml" ]]; then
        is_upgrade=1
        prev_compose="$work_dir/compose.yaml.bak"
        cp -p -- "$source_dir/compose.yaml" "$prev_compose"
        prev_cmd=(docker compose -p "$project_name")
        if [[ -f "$install_dir/.env" ]]; then
            prev_cmd+=(--env-file "$install_dir/.env")
        fi
        prev_cmd+=(-f "$source_dir/compose.yaml" config --images fqdb)
        prev_image="$("${prev_cmd[@]}" 2>/dev/null || true)"
    fi

    target_compose_sha=""
    if [[ "$version" == "$default_version" ]]; then
        target_compose_sha="$compose_sha256"
    else
        # Try reading compose_sha256 from release.json when upgrading to a different version.
        if curl -fsSL "$release_url/release.json" -o "$work_dir/release.json" 2>/dev/null; then
            target_compose_sha="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("compose_sha256",""))' "$work_dir/release.json" 2>/dev/null || true)"
        fi
    fi

    compose_updated=0
    if [[ ! -f "$source_dir/compose.yaml" ]] || [[ -n "$requested_version" && -n "$target_compose_sha" ]]; then
        curl -fsSL "$raw_base/v$version/compose.yaml" -o "$work_dir/compose.yaml"
        if [[ -n "$target_compose_sha" ]]; then
            verify_sha256 "$target_compose_sha" "$work_dir/compose.yaml"
        fi
        mkdir -p -- "$source_dir"
        mv -- "$work_dir/compose.yaml" "$source_dir/compose.yaml"
        compose_updated=1
    fi
    if [[ ! -f "$source_dir/compose.yaml" ]]; then
        printf '安装目录缺少 Compose 配置。请检查 %s。\n' "$source_dir" >&2
        return 1
    fi

    if grep -q '/run/fqdb-upgrade' "$source_dir/compose.yaml" 2>/dev/null; then
        mkdir -p -- "$source_dir/.upgrade"
        chmod 755 "$source_dir/.upgrade" 2>/dev/null || true
        if [[ -f "${BASH_SOURCE[0]:-}" ]] && grep -q 'main()' "${BASH_SOURCE[0]}" 2>/dev/null; then
            cp -p -- "${BASH_SOURCE[0]}" "$source_dir/install.sh" 2>/dev/null || true
        fi
        if [[ "${FQDB_DISABLE_HOST_UPDATER:-0}" != "1" ]] && command -v python3 >/dev/null 2>&1; then
            if [[ ! -f "$source_dir/fqdb_host_updater.py" ]] || (( is_upgrade )); then
                if curl -fsSL "$raw_base/v$version/scripts/fqdb_host_updater.py" -o "$work_dir/fqdb_host_updater.py" 2>/dev/null \
                    && grep -q 'class HostUpdater' "$work_dir/fqdb_host_updater.py" 2>/dev/null \
                    && python3 -m py_compile "$work_dir/fqdb_host_updater.py" >/dev/null 2>&1; then
                    mv -- "$work_dir/fqdb_host_updater.py" "$source_dir/fqdb_host_updater.py"
                fi
            fi
            if [[ -f "$source_dir/fqdb_host_updater.py" ]]; then
                script_arg=()
                if [[ -f "$source_dir/install.sh" ]]; then
                    script_arg=(--script "$source_dir/install.sh")
                fi
                python3 "$source_dir/fqdb_host_updater.py" \
                    --install-dir "$install_dir" \
                    --socket "$source_dir/.upgrade/upgrade.sock" \
                    "${script_arg[@]}" \
                    --ensure-daemon 2>/dev/null || true
            fi
        fi
    fi

    compose=(docker compose -p "$project_name")
    if [[ -f "$install_dir/.env" ]]; then
        compose+=(--env-file "$install_dir/.env")
    fi
    # Respect a custom image only if not explicitly passed --version.
    if [[ -n "$requested_version" ]] || [[ ! -f "$install_dir/.env" ]] || ! grep -Eq '^[[:space:]]*(export[[:space:]]+)?FQDB_IMAGE[[:space:]]*=' "$install_dir/.env"; then
        export FQDB_IMAGE="${FQDB_IMAGE:-$published_image}"
        if [[ -n "$requested_version" ]]; then
            export FQDB_IMAGE="$published_image"
        fi
    fi
    compose+=(-f "$source_dir/compose.yaml")

    pull_or_load_image() {
        local img="$1"
        if docker image inspect "$img" >/dev/null 2>&1 || docker pull "$img"; then
            return 0
        fi
        case "$(docker info --format '{{.OSType}}/{{.Architecture}}')" in
            linux/x86_64|linux/amd64) arch=amd64 ;;
            linux/aarch64|linux/arm64) arch=arm64 ;;
            *) printf '%s\n' '本版本提供 Linux amd64 和 arm64 镜像。' >&2; return 1 ;;
        esac
        local archive="fqdb-$version-linux-$arch.tar.gz"
        curl -fL --retry 2 "$release_url/$archive" -o "$work_dir/$archive" || return 1
        curl -fsSL --retry 2 "$release_url/$archive.sha256" -o "$work_dir/$archive.sha256" || return 1
        (
            cd "$work_dir" &&
            read -r checksum file < "$archive.sha256" &&
            [[ "$checksum" =~ ^[a-f0-9]{64}$ && "$file" == "$archive" ]] &&
            verify_sha256 "$checksum" "$archive" &&
            docker load --input "$archive"
        ) || return 1
        [[ "$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$img")" == "linux/$arch" ]]
    }

    rollback_upgrade() {
        if (( ! is_upgrade )); then
            return 0
        fi
        printf '%s\n' '升级失败，正在尝试回滚至上一版本…' >&2
        if [[ -n "$prev_compose" && -f "$prev_compose" ]]; then
            cp -p -- "$prev_compose" "$source_dir/compose.yaml"
        fi
        if [[ -n "$prev_image" ]]; then
            FQDB_IMAGE="$prev_image" "${compose[@]}" up -d --pull never --no-build --wait || true
        fi
    }

    target_image="$("${compose[@]}" config --images fqdb)"
    if [[ "$target_image" == "$published_image" ]]; then
        if ! pull_or_load_image "$published_image"; then
            if (( is_upgrade && compose_updated )) && [[ -n "$prev_compose" && -f "$prev_compose" ]]; then
                cp -p -- "$prev_compose" "$source_dir/compose.yaml"
            fi
            return 1
        fi
        if ! "${compose[@]}" up -d --pull never --no-build --wait; then
            rollback_upgrade
            return 1
        fi
    else
        if ! "${compose[@]}" up -d --no-build --wait; then
            rollback_upgrade
            return 1
        fi
    fi

    if (( is_upgrade )); then
        printf 'FreeQuantDB 已升级至 %s。数据、配置和订阅均已保留。\n' "$target_image"
    else
        printf 'FreeQuantDB 已启动。请打开下方的管理地址。\n'
        printf '提示：已默认开启后台 P2P 共享且默认不限速上传（持续做种会消耗上行流量），可在网页「下载管理 → 共享与限速」或运行 fqdb provider stop / fqdb settings --upload-limit 调整。\n'
    fi
    "${compose[@]}" exec -T fqdb fqdb gateway --url-only </dev/null
}

{
    main "$@"
}
