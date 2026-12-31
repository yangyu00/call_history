#!/usr/bin/env bash
# call_history 容器部署唯一入口
# 镜像 = 运行环境；代码/配置/data 全部由 -v <项目根>:/app 挂卷提供。
set -euo pipefail

IMAGE="${IMAGE:-docker.io/library/call_history:runtime}"
TEST_IMAGE="${TEST_IMAGE:-docker.io/library/call_history:test}"
API_CONTAINER_NAME="${CONTAINER_NAME:-call_history-api}"
IMPORTER_CONTAINER_NAME="${IMPORTER_CONTAINER_NAME:-call_history-importer}"
PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="${PROJECT_ROOT_OVERRIDE:-${PROJECT_ROOT}}"
HOST_UID="$(id -u)"
HOST_GID="$(id -g)"
ENV_FILE="${ENV_FILE:-${PROJECT_ROOT}/.env}"
TZ_VALUE="${TZ:-Asia/Shanghai}"
PORT_MAP="${PORT_MAP:-23456:23456}"
# 容器内 127.0.0.1 指向自己：.env 的 MYSQL_HOST 用 host.docker.internal，
# 由 --add-host 映射到宿主机网关（Linux docker >= 20.10）。0 = 不传该参数。
ADD_HOST_OPT="${ADD_HOST_OPT:-host.docker.internal:host-gateway}"
SECCOMP_OPT="${SECCOMP_OPT:-unconfined}"       # 0=不传 --security-opt
PULL_POLICY="${PULL_POLICY:-never}"            # 只用本地已 load/build 的引用
RESTART_POLICY="${RESTART_POLICY:-unless-stopped}"
STOP_TIMEOUT="${STOP_TIMEOUT:-180}"            # docker stop 等待优雅收尾的秒数
STARTUP_CHECK_SECONDS="${STARTUP_CHECK_SECONDS:-3}"
DOCKER_LOG_LIMIT="${DOCKER_LOG_LIMIT:-1}"
DOCKER_LOG_MAX_SIZE="${DOCKER_LOG_MAX_SIZE:-10m}"
DOCKER_LOG_MAX_FILE="${DOCKER_LOG_MAX_FILE:-3}"
LOG_FILE="${CH_RUN_LOG:-${PROJECT_ROOT}/data/run.log}"
RUN_LOG_MAX_BYTES="${RUN_LOG_MAX_BYTES:-20971520}"

# ---- 一键编排：./run.sh（默认 up）自动完成镜像 load / MySQL 容器 / 建表 / 应用启动 ----
AUTO_BOOTSTRAP="${AUTO_BOOTSTRAP:-1}"            # 0=跳过自动准备，沿用手工部署流程
IMAGE_DIR="${IMAGE_DIR:-${PROJECT_ROOT}/docker_image}"
MYSQL_IMAGE_FILE="${MYSQL_IMAGE_FILE:-}"         # 留空则在 IMAGE_DIR 按 *mysql* 探测
APP_IMAGE_FILE="${APP_IMAGE_FILE:-}"             # 留空则取 IMAGE_DIR 下非 mysql 的镜像包
MYSQL_IMAGE="${MYSQL_IMAGE:-mysql:8.0}"
MYSQL_CONTAINER_NAME="${MYSQL_CONTAINER_NAME:-call_history-mysql}"
MYSQL_ROOT_PASSWORD="${MYSQL_ROOT_PASSWORD:-liushui666}"
MYSQL_HOST_PORT="${MYSQL_HOST_PORT:-23608}"
MYSQL_DATA_DIR="${MYSQL_DATA_DIR:-${PROJECT_ROOT}/mysql_data}"
MYSQL_READY_RETRIES="${MYSQL_READY_RETRIES:-60}" # 首次初始化可能较慢，60*2s
MYSQL_READY_INTERVAL="${MYSQL_READY_INTERVAL:-2}"
# EXPECTED_SHARD_COUNT / EXPECTED_TABLE_PREFIX / EXPECTED_API_PORT 不在此处设默认值：
# 启动期由 resolve_shard_count() 一次 docker run 从挂卷代码的 config 单点解析，
# 避免 run.sh 与代码各维护一份分表数/表前缀/端口常量。

# 读取 .env 中已生效的键值（不解析注释，只取最后一个同名赋值行）。
env_value() {
    # 只 trim 两端空白并剥离成对引号；绝不删除值内部空格（否则含空格的
    # 目录/口令会被静默读错）。docker --env-file 注入时保留原始值。
    [[ -f "$ENV_FILE" ]] || return 0
    grep -E "^[[:space:]]*$1=" "$ENV_FILE" 2>/dev/null \
        | tail -1 | cut -d= -f2- \
        | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' \
              -e 's/^"//' -e 's/"$//' -e "s/^'//" -e "s/'$//" || true
}

# 时区一致性：.env 的 APP_TIMEZONE 必须与注入的 TZ 相同，否则窗口/文件名日期
# 会与进程本地时间错开（容器默认 UTC 时整体偏移，跨 00:00 时日期算错一天）。
# 只对真正要起容器的模式校验；help / logs / stop 不该被本地 TZ 拦住。
check_timezone_consistency() {
    [[ -f "$ENV_FILE" ]] || return 0
    local env_tz
    env_tz="$(env_value APP_TIMEZONE)"
    if [[ -n "$env_tz" && "$env_tz" != "$TZ_VALUE" ]]; then
        echo "错误: .env 的 APP_TIMEZONE=${env_tz} 与注入的 TZ=${TZ_VALUE} 不一致" >&2
        exit 2
    fi
}

# docker --env-file 不剥离成对引号，env_value() 为读取容错才剥离；若 .env 用了
# 引号，部署脚本读到的值（如 MYSQL_PORT/MYSQL_PASSWORD）会与容器内实际环境变量
# 静默错位。这里明确拒绝，把口径统一到「.env 值一律不加引号」。
reject_quoted_env_values() {
    [[ -f "$ENV_FILE" ]] || return 0
    local bad
    bad="$(grep -nE "^[[:space:]]*[A-Za-z_][A-Za-z0-9_]*=(\"[^\"]*\"|'[^']*')[[:space:]]*\$" \
        "$ENV_FILE" 2>/dev/null | head -1 || true)"
    if [[ -n "$bad" ]]; then
        echo "错误: ${ENV_FILE} 的值不能用引号包裹（docker --env-file 不剥离引号）: ${bad}" >&2
        echo "      请去掉成对引号后重试" >&2
        exit 2
    fi
}

# 源码版本：镜像 tag 不绑定挂卷代码；优先 git，其次对挂载卷内源码算内容指纹。
if [[ -z "${SOURCE_REVISION:-}" ]]; then
    SOURCE_REVISION="$(git -C "$PROJECT_ROOT" rev-parse --short HEAD 2>/dev/null || true)"
    if [[ -z "$SOURCE_REVISION" ]]; then
        SOURCE_REVISION="$(find "$PROJECT_ROOT/call_history" "$PROJECT_ROOT/tests" -type f -name '*.py' \
            -print0 2>/dev/null | sort -z | xargs -0 cat 2>/dev/null \
            | sha256sum 2>/dev/null | cut -c1-12 || true)"
    fi
    SOURCE_REVISION="${SOURCE_REVISION:-unknown}"
fi

# 模式唯一清单：case 分支与 usage() 由 tests/test_deploy_consistency.py 守卫一致性
MODES=(up api schedule once cleanup check exec test logs stop help)

usage() {
    cat <<'EOF'
用法: ./run.sh [--seccomp unconfined|0|<profile.json>] [模式] [参数...]

模式（详见 how_to_run.txt）:
  up                  默认：一次启动 api 与 schedule 两个常驻容器
  api                 只启动查询服务常驻容器（-p 映射 23456）
  schedule            只启动导入 daemon 常驻容器（含每日清理闭环）
  once YYYYMMDD       一次性补导容器（可加 --no-poll；独立容器名）
  cleanup             手工强制重跑当日清理（通常无需，daemon 已内聚日清理）
  check               python3 -m call_history.cli --check 离线自检
  exec <命令...>      透传任意命令覆盖 CMD（一次性容器）
  test                python3 -m pytest -q 离线回归（用 TEST_IMAGE）
  logs [api|schedule] 跟踪常驻容器日志（不停容器）
  stop                SIGTERM 优雅停止 api 与 importer 两个常驻容器，归档日志后删除（MySQL 容器保留）
  help                显示本帮助

全局选项:
  --seccomp <值>      默认 seccomp=unconfined / 0（不传 --security-opt）/ 自定义 profile
                      对 MySQL 容器与所有应用容器一致生效；已存在容器不重建，仅告警

环境变量:
  IMAGE=...                     运行时镜像，默认 docker.io/library/call_history:runtime
  TEST_IMAGE=...                自检镜像，默认 docker.io/library/call_history:test
  CONTAINER_NAME=...            api 常驻容器名，默认 call_history-api
  IMPORTER_CONTAINER_NAME=...   importer 常驻容器名，默认 call_history-importer
  PROJECT_ROOT_OVERRIDE=...     覆盖项目根（默认 run.sh 所在目录）
  ENV_FILE=...                  .env 路径，默认 <项目根>/.env（注入 --env-file）
  PORT_MAP=23456:23456          api 容器端口映射；容器侧端口须等于 config.API_PORT（sync_api_port 校验）
  ADD_HOST_OPT=host.docker.internal:host-gateway  容器内访问宿主机 MySQL；0=不传
  TZ=Asia/Shanghai              注入 -e TZ（须与 APP_TIMEZONE 一致）
  PULL_POLICY=never             --pull 取值（never=只用本地引用）
  RESTART_POLICY=unless-stopped 常驻容器重启策略
  STOP_TIMEOUT=180              stop 时 docker stop 等待优雅收尾的秒数
  STARTUP_CHECK_SECONDS=3       后台启动后的秒退检测等待秒数，0=关闭
  SECCOMP_OPT=unconfined        seccomp 设置，0 关闭 / 其它值换自定义 profile
                               对 MySQL 容器与所有应用容器一致生效
  CH_RUN_LOG=...                日志归档路径，默认 <项目根>/data/run.log
  RUN_LOG_MAX_BYTES=20971520    归档日志上限，超过后只保留最近一半
  DOCKER_LOG_LIMIT=1            1=限制容器 json-file 日志；非 json-file 驱动设 0
  DOCKER_LOG_MAX_SIZE=10m / DOCKER_LOG_MAX_FILE=3
  SOURCE_REVISION=...           源码版本，注入容器供 /ops/status 返回（默认 git > 源码指纹）

一键编排（默认 up 自动执行，AUTO_BOOTSTRAP=0 可跳过）：
  自动 load 镜像、创建 MySQL 容器、建库建账号、按 config.SHARD_COUNT 建表，
  再启动 api 与 importer 两个常驻容器。镜像包放入 docker_image/ 即可。
  完整步骤、端口/口令/分表数口径、环境变量清单与排障统一见
  how_to_run.txt 第 3~4 节（本处不重复，避免多处文档漂移）。

配置注入与一次性模式口径同样见 how_to_run.txt：.env 由 --env-file 注入，
改后需重启容器；每日清理由 daemon 内聚，无需编排层周期触发。
EOF
    printf '  全部模式: %s\n' "${MODES[*]}"
}

# 全局选项（必须写在模式之前）
while [[ $# -gt 0 ]]; do
    case "$1" in
        --seccomp)
            [[ $# -ge 2 ]] || { echo "错误: --seccomp 需要 unconfined / 0 / profile 路径" >&2; exit 2; }
            SECCOMP_OPT="$2"; shift 2 ;;
        *) break ;;
    esac
done

MODE="${1:-up}"
if [[ $# -gt 0 ]]; then shift; fi

# 只有真正要起容器的模式做部署配置一致性校验；logs / stop 属纯运维动作，
# 运维 shell 的本地 TZ 不该让「停服务」都被 exit 2 拦住。
if [[ "$MODE" != "help" && "$MODE" != "-h" && "$MODE" != "--help" \
      && "$MODE" != "logs" && "$MODE" != "stop" ]]; then
    check_timezone_consistency
    reject_quoted_env_values
fi

trim_run_log() {
    [[ -f "$LOG_FILE" ]] || return 0
    local size keep
    size="$(stat -c %s "$LOG_FILE" 2>/dev/null || printf '0')"
    if ! [[ "$size" =~ ^[0-9]+$ ]] || (( size <= RUN_LOG_MAX_BYTES )); then
        return 0
    fi
    keep=$(( RUN_LOG_MAX_BYTES / 2 ))
    if tail -c "$keep" "$LOG_FILE" > "${LOG_FILE}.trim" 2>/dev/null \
        && mv -f "${LOG_FILE}.trim" "$LOG_FILE" 2>/dev/null; then
        echo "归档日志超过 ${RUN_LOG_MAX_BYTES} 字节，已保留最近 ${keep} 字节" >&2
    else
        rm -f "${LOG_FILE}.trim" 2>/dev/null || true
    fi
}

archive_logs() {
    local container="$1"
    docker inspect "$container" >/dev/null 2>&1 || return 0
    mkdir -p "$(dirname -- "$LOG_FILE")" 2>/dev/null || return 0
    local since=""
    if [[ -f "${LOG_FILE}.since" ]]; then
        since="$(head -c 64 "${LOG_FILE}.since" | tr -d '\r\n')"
    fi
    local -a log_args=(--timestamps)
    if [[ -n "$since" ]]; then log_args+=(--since "$since"); fi
    {
        printf '\n===== %s  container=%s image=%s source=%s =====\n' \
            "$(date '+%Y-%m-%d %H:%M:%S %z')" "$container" "$IMAGE" "$SOURCE_REVISION"
        docker logs "${log_args[@]}" "$container" 2>&1 || true
    } >> "$LOG_FILE" || echo "警告: 日志归档写入失败: $LOG_FILE" >&2
    date -u '+%Y-%m-%dT%H:%M:%SZ' > "${LOG_FILE}.since" 2>/dev/null || true
    trim_run_log
}

# seccomp 是全局选项：MySQL 容器、应用常驻容器、一次性容器都用同一份判定，
# 避免「应用容器 unconfined、MySQL 容器却用默认 profile」的口径分叉。
# SECCOMP_OPT=0 表示不传 --security-opt；其它值（默认 unconfined / 自定义 profile）原样下发。
seccomp_args() {
    SECCOMP_ARGS=()
    if [[ "$SECCOMP_OPT" != "0" ]]; then
        SECCOMP_ARGS=(--security-opt "seccomp=${SECCOMP_OPT}")
    fi
}

# 公共运行时参数：所有容器一致
common_args() {
    DOCKER_ARGS=(
        --user "${HOST_UID}:${HOST_GID}"
        -v "${PROJECT_ROOT}:/app"
        -w /app
        -e "TZ=${TZ_VALUE}"
        -e "SOURCE_REVISION=${SOURCE_REVISION}"
        --env-file "$ENV_FILE"
        --pull "$PULL_POLICY"
    )
    if [[ "$ADD_HOST_OPT" != "0" ]]; then
        DOCKER_ARGS+=(--add-host "$ADD_HOST_OPT")
    fi
    seccomp_args
    DOCKER_ARGS+=("${SECCOMP_ARGS[@]}")
}

log_opts() {
    if [[ "$DOCKER_LOG_LIMIT" == "1" ]]; then
        DOCKER_ARGS+=(
            --log-opt "max-size=${DOCKER_LOG_MAX_SIZE}"
            --log-opt "max-file=${DOCKER_LOG_MAX_FILE}"
        )
    fi
}

prepare_name() {
    local name="$1"
    docker inspect "$name" >/dev/null 2>&1 || return 0
    local state
    state="$(docker inspect -f '{{.State.Status}}' "$name" 2>/dev/null || echo unknown)"
    if [[ "$state" == "running" ]]; then
        echo "错误: 容器 $name 正在运行；用 ./run.sh logs 看日志，或 ./run.sh stop 停止后重试" >&2
        exit 1
    fi
    archive_logs "$name"
    docker rm -f "$name" >/dev/null || true
}

startup_check() {
    local name="$1" code
    [[ "$STARTUP_CHECK_SECONDS" == "0" ]] && return 0
    sleep "$STARTUP_CHECK_SECONDS"
    local restarts state
    restarts="$(docker inspect -f '{{.RestartCount}}' "$name" 2>/dev/null || echo 0)"
    if [[ "$restarts" =~ ^[0-9]+$ ]] && (( restarts > 0 )); then
        echo "警告: 容器 $name 已自动重启 ${restarts} 次（可能崩溃循环），请查 ./run.sh logs" >&2
    fi
    state="$(docker inspect -f '{{.State.Status}}' "$name" 2>/dev/null || echo missing)"
    if [[ "$state" != "running" && "$state" != "missing" ]]; then
        code="$(docker inspect -f '{{.State.ExitCode}}' "$name" 2>/dev/null || echo '?')"
        archive_logs "$name"
        echo "----- 启动日志（已归档到 $LOG_FILE）-----"
        docker logs "$name" 2>&1 || true
        echo "------------------------------------------"
        # 常驻容器启动后秒退，即使 exit=0 也是「服务没起来」，不能删容器后
        # 报成功（startup_check 只用于 start_resident，正常不会自然退出 0）。
        echo "启动失败（exit=$code），容器已保留为 $name" >&2
        exit 1
    fi
}

start_resident() {
    # $1=容器名 $2=是否 api（1=带端口映射与镜像 HEALTHCHECK）$3..=命令
    local name="$1"; shift
    local is_api="$1"; shift
    # api 可绕过 bootstrap_all 单独启动，端口契约仍必须校验：镜像 HEALTHCHECK
    # 固定探 config.API_PORT，PORT_MAP 容器侧错配会静默变成 unhealthy。
    # up 模式已由 bootstrap_all 解析过契约，这里只补解析、不重复 docker run。
    if [[ "$is_api" == "1" ]]; then
        if [[ -z "${EXPECTED_API_PORT:-}" ]]; then
            resolve_shard_count
        fi
        sync_api_port
    fi
    prepare_name "$name"
    common_args
    DOCKER_ARGS+=(--name "$name" -d --restart "$RESTART_POLICY")
    log_opts
    if [[ "$is_api" == "1" ]]; then
        DOCKER_ARGS+=(-p "$PORT_MAP")
    else
        # 镜像 HEALTHCHECK 探 api 端口，importer 容器无此监听，必须关闭
        DOCKER_ARGS+=(--no-healthcheck)
    fi
    echo "容器 : $name"
    echo "命令 : $*"
    if ! CONTAINER_ID="$(docker run "${DOCKER_ARGS[@]}" "$IMAGE" "$@")"; then
        echo "错误: docker run 创建容器失败（镜像 $IMAGE 是否存在？）" >&2
        exit 1
    fi
    echo "容器ID: $CONTAINER_ID"
    startup_check "$name"
}

run_once_container() {
    # 一次性/交互容器：独立名字、前台、--rm、禁用镜像级健康检查
    # $1=镜像引用，$2..=命令
    local image="$1"; shift
    local task_name="${API_CONTAINER_NAME}-task-$(date +%Y%m%d%H%M%S)-$$"
    common_args
    DOCKER_ARGS+=(--name "$task_name" --rm -i --no-healthcheck)
    if [[ -t 0 ]]; then DOCKER_ARGS+=(-t); fi
    echo "容器 : $task_name（一次性，退出即清理）"
    echo "命令 : $*"
    exec docker run "${DOCKER_ARGS[@]}" "$image" "$@"
}

# ---------------------------------------------------------------- 一键编排
_mysql_files=()
_app_files=()

discover_image_files() {
    # 按文件名探测 docker_image/ 下的镜像包：含 mysql 的给 MySQL，其余给本项目。
    local f base
    [[ -d "$IMAGE_DIR" ]] || return 0
    while IFS= read -r f; do
        base="$(basename "$f")"
        if [[ "$base" == *mysql* ]]; then
            _mysql_files+=("$f")
        else
            _app_files+=("$f")
        fi
    done < <(find "$IMAGE_DIR" -maxdepth 1 -type f \
        \( -name '*.tar' -o -name '*.tar.gz' -o -name '*.tgz' \) -print 2>/dev/null | sort || true)
}

ensure_image() {
    # $1=期望引用 $2=镜像包路径 $3=用途；已 load 则跳过，未 load 则 load 并对齐 tag。
    local ref="$1" file="$2" kind="$3" out loaded id
    if docker image inspect "$ref" >/dev/null 2>&1; then
        echo "[bootstrap] ${kind} 镜像已加载: ${ref}"
        return 0
    fi
    if [[ -z "$file" || ! -f "$file" ]]; then
        echo "错误: ${kind} 镜像 ${ref} 未加载，且 ${IMAGE_DIR} 下找不到对应镜像包；" >&2
        echo "      把两个镜像包放进 ${IMAGE_DIR}/，或用 MYSQL_IMAGE_FILE / APP_IMAGE_FILE 指定路径" >&2
        exit 1
    fi
    echo "[bootstrap] 加载 ${kind} 镜像包: ${file}"
    if ! out="$(docker load -i "$file" 2>&1)"; then
        echo "$out" >&2
        exit 1
    fi
    printf '%s\n' "$out"
    loaded="$(printf '%s\n' "$out" | sed -n 's/^Loaded image: //p' | tail -1)"
    if [[ -n "$loaded" ]]; then
        # tar 内 tag 与约定引用不一致时补打一个约定 tag，后续统一按 ref 使用
        if ! docker image inspect "$ref" >/dev/null 2>&1; then
            docker tag "$loaded" "$ref" >/dev/null
            echo "[bootstrap] 镜像引用对齐: ${loaded} -> ${ref}"
        fi
    else
        id="$(printf '%s\n' "$out" | sed -n 's/^Loaded image ID: //p' | tail -1)"
        if [[ -n "$id" ]]; then
            docker tag "$id" "$ref" >/dev/null
            echo "[bootstrap] 镜像包无 tag，已按 ${id} 打上 ${ref}"
        fi
    fi
    if ! docker image inspect "$ref" >/dev/null 2>&1; then
        echo "错误: ${kind} 镜像包已 load，但找不到引用 ${ref}；请用 MYSQL_IMAGE / IMAGE 指定实际 tag" >&2
        exit 1
    fi
    echo "[bootstrap] ${kind} 镜像就绪: ${ref}"
}

ensure_mysql_container() {
    # 数据目录不存在则创建；容器不存在则创建，已存在但未运行则 start，绝不重建以免动数据。
    local state cur_seccomp seccomp_desc
    mkdir -p "$MYSQL_DATA_DIR"
    echo "[bootstrap] MySQL 数据目录: ${MYSQL_DATA_DIR}（-v 到 /var/lib/mysql）"
    if docker inspect "$MYSQL_CONTAINER_NAME" >/dev/null 2>&1; then
        state="$(docker inspect -f '{{.State.Status}}' "$MYSQL_CONTAINER_NAME" 2>/dev/null || echo unknown)"
        if [[ "$state" == "running" ]]; then
            echo "[bootstrap] MySQL 容器已在运行: ${MYSQL_CONTAINER_NAME}"
        else
            echo "[bootstrap] 启动已存在的 MySQL 容器: ${MYSQL_CONTAINER_NAME}（原状态 ${state}）"
            docker start "$MYSQL_CONTAINER_NAME" >/dev/null
        fi
        # 已存在容器不重建（护住 mysql_data/），但要核对 seccomp 口径：
        # 若它是用默认 profile 起的，明确提示如何使其对齐，不做静默放行。
        if [[ "$SECCOMP_OPT" != "0" ]]; then
            cur_seccomp="$(docker inspect -f '{{.HostConfig.SecurityOpt}}' "$MYSQL_CONTAINER_NAME" 2>/dev/null || true)"
            if [[ "$cur_seccomp" != *"seccomp=${SECCOMP_OPT}"* ]]; then
                echo "[bootstrap] 警告: MySQL 容器当前 SecurityOpt=${cur_seccomp:-<空>}，未包含 seccomp=${SECCOMP_OPT}" >&2
                echo "[bootstrap]        已存在容器不重建；如需生效先 docker rm ${MYSQL_CONTAINER_NAME}（数据仍在 mysql_data/）再 ./run.sh" >&2
            fi
        fi
        echo "[bootstrap] 提示: 已存在容器不重建；要改端口/挂载/seccomp 请先 docker rm ${MYSQL_CONTAINER_NAME}（数据仍在 mysql_data/）"
    else
        if [[ "$SECCOMP_OPT" == "0" ]]; then
            seccomp_desc="seccomp=已关闭"
        else
            seccomp_desc="seccomp=${SECCOMP_OPT}"
        fi
        echo "[bootstrap] 创建 MySQL 容器: ${MYSQL_CONTAINER_NAME}（${MYSQL_HOST_PORT}:3306, ${seccomp_desc}）"
        seccomp_args
        docker run -d --name "$MYSQL_CONTAINER_NAME" \
            --restart "$RESTART_POLICY" \
            "${SECCOMP_ARGS[@]}" \
            -e "MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD}" \
            -e "MYSQL_ROOT_HOST=%" \
            -p "${MYSQL_HOST_PORT}:3306" \
            -v "${MYSQL_DATA_DIR}:/var/lib/mysql" \
            "$MYSQL_IMAGE" >/dev/null
    fi
}

wait_mysql_ready() {
    # mysqladmin ping 不校验鉴权：首次初始化时空口令临时服务器阶段就会报 alive，
    # 编排抢在 ALTER USER 设口令之前执行 CREATE DATABASE/USER，撞 1045。
    # 用真鉴权 SELECT 1：口令未设好或不对都失败，天然等到正式服务可用。
    local i
    for ((i = 1; i <= MYSQL_READY_RETRIES; i++)); do
        if docker exec -e "MYSQL_PWD=${MYSQL_ROOT_PASSWORD}" "$MYSQL_CONTAINER_NAME" \
            mysql -uroot -N -B -e 'SELECT 1' >/dev/null 2>&1; then
            echo "[bootstrap] MySQL 已就绪"
            return 0
        fi
        sleep "$MYSQL_READY_INTERVAL"
    done
    echo "错误: MySQL 在 $((MYSQL_READY_RETRIES * MYSQL_READY_INTERVAL))s 内未就绪，请看 docker logs ${MYSQL_CONTAINER_NAME}" >&2
    echo "      若 mysql_data/ 为已初始化的旧卷，改 MYSQL_ROOT_PASSWORD 不生效（需 ALTER USER 或移走数据卷重建）" >&2
    exit 1
}

mysql_exec() {
    docker exec -e "MYSQL_PWD=${MYSQL_ROOT_PASSWORD}" "$MYSQL_CONTAINER_NAME" \
        mysql -uroot -N -B -e "$1"
}

sync_env_port() {
    # 应用容器经 host.docker.internal:<MYSQL_HOST_PORT> 连库，.env 的 MYSQL_PORT
    # 必须一致。run.sh 是运行入口，不写回版本库内的 .env（避免并发部署互相
    # 覆盖、脏工作区与「部署脚本悄悄改配置」）；不一致就明确报错并给出指引。
    local cur
    cur="$(env_value MYSQL_PORT)"
    [[ "$cur" == "$MYSQL_HOST_PORT" ]] && return 0
    echo "错误: ${ENV_FILE} 的 MYSQL_PORT=${cur:-<空>} 与 MYSQL_HOST_PORT=${MYSQL_HOST_PORT} 不一致" >&2
    echo "      请手工把 .env 的 MYSQL_PORT 改为 ${MYSQL_HOST_PORT} 后重试" >&2
    exit 2
}

ensure_database_and_user() {
    # 建库与应用账号幂等；应用账号口令仍取 .env 的 MYSQL_PASSWORD，不新增第二份真源。
    local db user pwd esc
    db="$(env_value MYSQL_DB)"; db="${db:-call_history}"
    user="$(env_value MYSQL_USER)"; user="${user:-call_history}"
    pwd="$(env_value MYSQL_PASSWORD)"; pwd="${pwd:-call_history_pwd}"
    esc="${pwd//\'/\\\'}"
    mysql_exec "CREATE DATABASE IF NOT EXISTS \`${db}\` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
                CREATE USER IF NOT EXISTS '${user}'@'%' IDENTIFIED BY '${esc}';
                GRANT ALL PRIVILEGES ON \`${db}\`.* TO '${user}'@'%';
                FLUSH PRIVILEGES;" >/dev/null
    echo "[bootstrap] 库与账号已确认: ${db} / ${user}"
}

ensure_schema() {
    # 检查 import_log 与分表数量；不齐才用应用镜像执行 --init-db（DDL 本身幂等）。
    local db logs shards
    db="$(env_value MYSQL_DB)"; db="${db:-call_history}"
    logs="$(mysql_exec "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='${db}' AND table_name='import_log';" 2>/dev/null || echo 0)"
    shards="$(mysql_exec "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='${db}' AND table_name REGEXP '^${EXPECTED_TABLE_PREFIX}[0-9]+$';" 2>/dev/null || echo 0)"
    if [[ "${logs:-0}" -ge 1 && "${shards:-0}" -ge "$EXPECTED_SHARD_COUNT" ]]; then
        echo "[bootstrap] 表已齐备（import_log + ${shards} 张分表），跳过建表"
        return 0
    fi
    echo "[bootstrap] 表未齐备（import_log=${logs:-0}, 分表=${shards:-0}/${EXPECTED_SHARD_COUNT}），执行 --init-db"
    # 不用 ./run.sh exec：它内部 exec docker run 会替换本进程，后续启动不会执行。
    common_args
    DOCKER_ARGS+=(--name "${API_CONTAINER_NAME}-initdb-$(date +%Y%m%d%H%M%S)-$$" --rm -i --no-healthcheck)
    docker run "${DOCKER_ARGS[@]}" "$IMAGE" python3 -m call_history.cli --init-db
    echo "[bootstrap] 建表完成"
}

resolve_shard_count() {
    # 部署契约单点解析：一次 docker run 从挂卷代码的 config 读出分表数、
    # 表前缀与 API 端口，避免 run.sh 自己维护第二份常量。
    # 镜像 tag 与挂卷代码无绑定关系，但二者在本次部署里是同一份运行组合。
    common_args
    local values
    values="$(docker run --rm --no-healthcheck "${DOCKER_ARGS[@]}" \
        "$IMAGE" python3 -c 'from call_history import config; print(config.SHARD_COUNT); print(config.TABLE_PREFIX); print(config.API_PORT)' \
        2>/dev/null || true)"
    EXPECTED_SHARD_COUNT="$(printf '%s\n' "$values" | sed -n '1p')"
    EXPECTED_TABLE_PREFIX="$(printf '%s\n' "$values" | sed -n '2p')"
    EXPECTED_API_PORT="$(printf '%s\n' "$values" | sed -n '3p')"
    if ! [[ "$EXPECTED_SHARD_COUNT" =~ ^[0-9]+$ ]] || (( EXPECTED_SHARD_COUNT < 1 )); then
        echo "错误: 无法从镜像内 config.SHARD_COUNT 解析分表数（得到 '${EXPECTED_SHARD_COUNT}'）" >&2
        exit 2
    fi
    if ! [[ "$EXPECTED_TABLE_PREFIX" =~ ^[A-Za-z0-9_]+$ ]]; then
        echo "错误: 无法从镜像内 config.TABLE_PREFIX 解析表前缀（得到 '${EXPECTED_TABLE_PREFIX}'）" >&2
        exit 2
    fi
    if ! [[ "$EXPECTED_API_PORT" =~ ^[0-9]+$ ]] \
       || (( EXPECTED_API_PORT < 1 || EXPECTED_API_PORT > 65535 )); then
        echo "错误: 无法从镜像内 config.API_PORT 解析端口（得到 '${EXPECTED_API_PORT}'）" >&2
        exit 2
    fi
    echo "[bootstrap] 部署契约取自 config: 分表数=${EXPECTED_SHARD_COUNT}, 表前缀=${EXPECTED_TABLE_PREFIX}, API 端口=${EXPECTED_API_PORT}"
}

sync_api_port() {
    # PORT_MAP 的容器侧端口必须与 config.API_PORT 一致（api.py 监听它，
    # 镜像 HEALTHCHECK 也探它）；宿主侧端口可自由映射。
    local internal="${PORT_MAP##*:}"
    [[ "$internal" == "$EXPECTED_API_PORT" ]] && return 0
    echo "错误: PORT_MAP=${PORT_MAP} 的容器侧端口 ${internal} 与 config.API_PORT=${EXPECTED_API_PORT} 不一致" >&2
    echo "      请改 PORT_MAP（宿主端口可自定义），或同步 config.API_PORT 与镜像 EXPOSE/HEALTHCHECK" >&2
    exit 2
}

bootstrap_all() {
    echo "===== 一键部署准备 ====="
    discover_image_files
    if [[ -z "$MYSQL_IMAGE_FILE" && ${#_mysql_files[@]} -gt 0 ]]; then MYSQL_IMAGE_FILE="${_mysql_files[0]}"; fi
    if [[ -z "$APP_IMAGE_FILE" && ${#_app_files[@]} -gt 0 ]]; then APP_IMAGE_FILE="${_app_files[0]}"; fi
    ensure_image "$MYSQL_IMAGE" "$MYSQL_IMAGE_FILE" "MySQL"
    ensure_mysql_container
    wait_mysql_ready
    sync_env_port
    ensure_database_and_user
    # 自动建表要借用应用镜像执行 --init-db，故本项目镜像的「load」提前到建表之前；
    # 「启动」仍严格是最后一步，符合一键部署顺序。
    ensure_image "$IMAGE" "$APP_IMAGE_FILE" "本项目"
    resolve_shard_count
    sync_api_port
    ensure_schema
    echo "===== 准备完成，开始启动应用容器 ====="
}

case "$MODE" in
    up)
        if [[ "$AUTO_BOOTSTRAP" == "1" ]]; then
            bootstrap_all
        fi
        # 一键部署可重复执行：**逐容器**判断状态。只判「两个都在跑」会在
        # 一个容器挂掉时先走 prepare_name 撞上仍在跑的那个、exit 1，
        # 导致缺失的容器永远补不起来。running 的直接跳过，其余各自拉起。
        started=0
        if [[ "$(docker inspect -f '{{.State.Status}}' "$API_CONTAINER_NAME" 2>/dev/null || echo missing)" == "running" ]]; then
            echo "查询容器已在运行，跳过启动: $API_CONTAINER_NAME"
        else
            start_resident "$API_CONTAINER_NAME" 1 python3 -m call_history.api
            started=$((started + 1))
        fi
        if [[ "$(docker inspect -f '{{.State.Status}}' "$IMPORTER_CONTAINER_NAME" 2>/dev/null || echo missing)" == "running" ]]; then
            echo "导入容器已在运行，跳过启动: $IMPORTER_CONTAINER_NAME"
        else
            start_resident "$IMPORTER_CONTAINER_NAME" 0 python3 -m call_history.cli --daemon
            started=$((started + 1))
        fi
        if (( started == 0 )); then
            echo "两个常驻容器均已在运行，跳过启动（如需重启用 ./run.sh stop 后再 ./run.sh）"
        fi
        echo "常驻容器已就绪；每日清理由 importer daemon 内聚执行，无需外部编排"
        echo "看日志: ./run.sh logs [api|schedule]；停服务: ./run.sh stop"
        echo "源码版本: $SOURCE_REVISION（也可查 curl localhost:23456/ops/status）"
        exit 0 ;;
    api)
        start_resident "$API_CONTAINER_NAME" 1 python3 -m call_history.api
        exit 0 ;;
    schedule)
        start_resident "$IMPORTER_CONTAINER_NAME" 0 python3 -m call_history.cli --daemon
        exit 0 ;;
    once)
        [[ $# -ge 1 ]] || { echo "错误: once 模式需要日期 YYYYMMDD" >&2; usage >&2; exit 2; }
        run_once_container "$IMAGE" python3 -m call_history.cli --once --date "$@" ;;
    cleanup)
        run_once_container "$IMAGE" python3 -m call_history.cli --cleanup ;;
    check)
        run_once_container "$IMAGE" python3 -m call_history.cli --check ;;
    exec)
        [[ $# -ge 1 ]] || { echo "错误: exec 模式需要命令" >&2; usage >&2; exit 2; }
        run_once_container "$IMAGE" "$@" ;;
    test)
        run_once_container "$TEST_IMAGE" python3 -m pytest -q ;;
    logs)
        which="${1:-api}"
        if [[ "$which" == "api" ]]; then
            name="$API_CONTAINER_NAME"
        elif [[ "$which" == "schedule" || "$which" == "importer" ]]; then
            name="$IMPORTER_CONTAINER_NAME"
        else
            echo "错误: logs 只接受 api / schedule" >&2; exit 2
        fi
        docker inspect "$name" >/dev/null 2>&1 || { echo "容器 $name 不存在；持久日志见 $LOG_FILE" >&2; exit 1; }
        exec docker logs -f "$name" ;;
    stop)
        for name in "$IMPORTER_CONTAINER_NAME" "$API_CONTAINER_NAME"; do
            if docker inspect "$name" >/dev/null 2>&1; then
                state="$(docker inspect -f '{{.State.Status}}' "$name" 2>/dev/null || echo unknown)"
                if [[ "$state" == "running" ]]; then
                    echo "发送 SIGTERM 并等待至多 ${STOP_TIMEOUT}s：$name"
                    docker stop -t "$STOP_TIMEOUT" "$name" || \
                        echo "警告: $name 优雅停止未完成，后续将强制清理" >&2
                fi
                archive_logs "$name"
                docker rm -f "$name"
                echo "已停止并删除 $name；日志归档: $LOG_FILE"
            fi
        done
        exit 0 ;;
    help|-h|--help) usage; exit 0 ;;
    *) echo "错误: 未知模式 '$MODE'" >&2; usage >&2; exit 2 ;;
esac
