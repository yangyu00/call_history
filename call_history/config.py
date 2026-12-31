"""
call_history 集中配置 —— 全项目唯一默认值真源。

优先级：容器环境变量（由 run.sh 的 --env-file 注入） > 本文件的内置默认值。
镜像只是运行环境，不承载项目代码与配置文件；运行期由
`-v <项目根>:/app` 挂卷提供源码与配置，进程环境变量由 docker 注入，
本模块只从进程环境变量读取配置。

校验分两层，都在启动期显式调用（模块导入期只解析环境变量类型与 IANA 时区，
策略/容量约束不在此抛异常，便于离线自检与测试）：
  · validate_runtime() —— 连接必需项与运行时通用约束，API / CLI 都调用；
  · validate()         —— 在前者之上追加导入窗口/补导水位/僵死阈值约束，仅 CLI 调用。
"""
from __future__ import annotations

import os
import re
import zlib
from datetime import date, datetime, time, timedelta
from functools import lru_cache
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

# 项目根目录（call_history/config.py -> 上溯一级）。
# 挂卷部署下恒等于 /app；.env 与 data/ 都锚定在这里，不随包目录移动而漂移。
BASE_DIR = Path(__file__).resolve().parents[1]


class ConfigurationError(RuntimeError):
    """配置非法：由启动路径汇总报出，不污染模块导入。"""


# 记录「确实由容器环境变量注入」的键。内置默认值只用于离线自检与测试，
# 生产启动时 validate_runtime() 会拒绝「连接参数未注入、静默回落默认值」。
ENV_INJECTED: set[str] = set()

_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off"}


def _get(key: str, default, cast=str):
    value = os.getenv(key)
    if value is None or value == "":
        return default
    ENV_INJECTED.add(key)
    try:
        return cast(value)
    except (TypeError, ValueError) as exc:
        raise ConfigurationError(
            f"配置项 {key}={value!r} 无法解析为 {getattr(cast, '__name__', str(cast))}"
        ) from exc


def _get_bool(key: str, default: bool) -> bool:
    value = os.getenv(key)
    if value is None or value == "":
        return default
    ENV_INJECTED.add(key)
    normalized = value.strip().lower()
    if normalized in _TRUE:
        return True
    if normalized in _FALSE:
        return False
    raise ConfigurationError(f"配置项 {key}={value!r} 必须是布尔值（1/0/true/false/yes/no/on/off）")


# ---------------------------------------------------------------- 时区 / 时钟
# 全项目唯一的「当前时刻」来源。窗口、文件名日期、补导水位、本地文件 mtime
# 阈值一律基于它，避免主机 UTC 与业务时区错开一天，也让测试可以单点冻结时钟。
APP_TIMEZONE = _get("APP_TIMEZONE", "Asia/Shanghai")
try:
    APP_TZ = ZoneInfo(APP_TIMEZONE)
except (ZoneInfoNotFoundError, ValueError) as exc:
    raise ConfigurationError(
        f"APP_TIMEZONE={APP_TIMEZONE!r} 不是有效的 IANA 时区（如 Asia/Shanghai）"
    ) from exc


def now() -> datetime:
    """当前时刻（aware，业务时区）。"""
    return datetime.now(APP_TZ)


def today() -> date:
    """当前业务日期（生成日）；窗口、水位、文件名日期都以此为准。"""
    return now().date()


def now_naive() -> datetime:
    """业务时区的墙钟时间（naive），写入 DATETIME 列的唯一时钟来源。

    时间戳不取 SQL 侧当前时间：MySQL 会话时区与应用时区可能不一致，
    运维看到的时间戳会与业务日期差若干小时，口径割裂。
    """
    return now().replace(tzinfo=None)


def wall_timestamp() -> float:
    """墙上钟绝对秒数（唯一来源），用于本地文件 mtime 阈值。"""
    return now().timestamp()


# ---------------------------------------------------------------- SFTP / 文件
SFTP_HOST = _get("SFTP_HOST", "127.0.0.1")
SFTP_PORT = _get("SFTP_PORT", 22, int)
SFTP_USER = _get("SFTP_USER", "dev")
SFTP_PASSWORD = _get("SFTP_PASSWORD", "dev")
SFTP_REMOTE_DIR = _get("SFTP_REMOTE_DIR", "/tmp")
SFTP_CONNECT_TIMEOUT = _get("SFTP_CONNECT_TIMEOUT", 30, int)
# 复用 SSH/SFTP 长连接：窗口内每次探测复用会话；断连自动重建并重试一次
SFTP_REUSE_SESSION = _get_bool("SFTP_REUSE_SESSION", True)

FILE_PREFIX = "F09297"
FILE_MIDDLE = "000000"
FILE_EXT = ".csv"
# 只按精确文件名 F09297{YYYYMMDD}000000.csv 拉取；同目录的
# F09297{YYYYMMDD}.CHK 完成标志文件不读取、不作为就绪条件、不做任何处理。

LOCAL_INCOMING_DIR = BASE_DIR / _get("LOCAL_INCOMING_DIR", "data/incoming")
LOCAL_ARCHIVE_DIR = BASE_DIR / _get("LOCAL_ARCHIVE_DIR", "data/archive")

# 上游当天 08:40 左右产出「当天日期」的文件，故取今天
IMPORT_DATE_OFFSET_DAYS = _get("IMPORT_DATE_OFFSET_DAYS", 0, int)
# 补导水位：每次调度从该天数内最早「仍需尝试」的日期开始，而非只看今天
CATCHUP_DAYS = _get("CATCHUP_DAYS", 7, int)
# 同一文件日期连续失败达到该次数后暂时退出补导水位（成功后清零）
MAX_IMPORT_ATTEMPTS = _get("MAX_IMPORT_ATTEMPTS", 5, int)
# 触顶后的冷却秒数：冷却结束自动重新纳入补导水位（每次重试失败刷新 finished_at，
# 自然形成「每冷却一轮重试一次」的退避），故障恢复后无需人工 --date 逐日补导
ATTEMPT_COOLDOWN_SECONDS = _get("ATTEMPT_COOLDOWN_SECONDS", 3600, int)
# 单轮调度最多处理的目标日期数；validate() 强校验 >= CATCHUP_DAYS + 1
MAX_TARGETS_PER_ROUND = _get("MAX_TARGETS_PER_ROUND", 8, int)

# ---------------------------------------------------------------- MySQL 8.0
MYSQL_HOST = _get("MYSQL_HOST", "127.0.0.1")
MYSQL_PORT = _get("MYSQL_PORT", 3306, int)
MYSQL_USER = _get("MYSQL_USER", "call_history")
MYSQL_PASSWORD = _get("MYSQL_PASSWORD", "dev")
MYSQL_DB = _get("MYSQL_DB", "call_history")
MYSQL_CHARSET = "utf8mb4"

# 部署连接参数必须由 --env-file 注入，缺失即启动期报错，不静默回落内置默认值。
REQUIRED_DEPLOY_KEYS = (
    "SFTP_HOST", "SFTP_USER", "SFTP_PASSWORD", "SFTP_REMOTE_DIR",
    "MYSQL_HOST", "MYSQL_USER", "MYSQL_PASSWORD", "MYSQL_DB",
)

# 按手机号分表数量：150 万行/日 * 183 ≈ 2.7亿行，100 张表每表约 270 万行
SHARD_COUNT = _get("SHARD_COUNT", 100, int)
TABLE_PREFIX = _get("TABLE_PREFIX", "call_record_")
SHARD_WIDTH = len(str(SHARD_COUNT - 1))

# 每个分片独立缓冲到该行数才 flush（不是全局行数），避免 100 次小批量 executemany
BATCH_SIZE = _get("BATCH_SIZE", 5000, int)
# 全部分片缓冲的峰值驻留上限（行元组），validate() 启动期强校验，避免调大
# BATCH_SIZE / SHARD_COUNT 后把 150 万行文件的导入进程撑爆内存
MAX_BUFFERED_ROWS = _get("MAX_BUFFERED_ROWS", 1_000_000, int)
# 单次导入「有效行数」下限：低于它视为占位文件 / 上游格式漂移，落 failed 而非 done。
# 0 行或全脏数据一旦被 mark_done，该日期就从补导水位永久消失，属静默漏导；
# 判定放在 import_file 状态机（成功定义处），解析层仍保持纯流式语义。
MIN_IMPORT_ROWS = _get("MIN_IMPORT_ROWS", 1000, int)
DELETE_BATCH_SIZE = _get("DELETE_BATCH_SIZE", 10000, int)
POOL_SIZE = _get("POOL_SIZE", 8, int)
# 多号码查询并发度，不超过连接池容量
QUERY_WORKERS = _get("QUERY_WORKERS", 8, int)
# 单号码返回的最大流水号条数（0 表示不限，不建议在生产开启）
QUERY_LIMIT = _get("QUERY_LIMIT", 1000, int)
# 单次查询接口最长等待（秒）：并发批量请求叠加时给尾延迟一个上界，不无界排队
QUERY_TIMEOUT_SECONDS = _get("QUERY_TIMEOUT_SECONDS", 15, int)
# 在途查询任务的排队位上限；0 = 按 worker 数与单次请求上限自动推导（见 query_queue_size）。
# 在途容量 = QUERY_WORKERS + 排队位，由 _BoundedExecutor 的非阻塞信号量抢占：
# asyncio.wait_for 取消协程并不会取消已提交/排队的线程，无限收任务会让 504
# 之后继续堆任务、API 迟迟恢复不过来；但也不能把 _work_queue 换成有界 Queue，
# 那会在事件循环线程里做阻塞 put。满载直接拒绝（QueryBusy -> 503）才是正解。
QUERY_QUEUE_SIZE = _get("QUERY_QUEUE_SIZE", 0, int)
# PyMySQL 连接级超时（秒）：必须 <= QUERY_TIMEOUT_SECONDS，否则线程被网络黑洞
# 挂住时连接池无法释放，wait_for 只是「响应上界」而非「资源上界」。
MYSQL_CONNECT_TIMEOUT = _get("MYSQL_CONNECT_TIMEOUT", 10, int)
MYSQL_READ_TIMEOUT = _get("MYSQL_READ_TIMEOUT", 10, int)
MYSQL_WRITE_TIMEOUT = _get("MYSQL_WRITE_TIMEOUT", 10, int)
# running / 清理 running 状态超过该秒数视为僵死进程残留
STALE_RUNNING_SECONDS = _get("STALE_RUNNING_SECONDS", 7200, int)
# 跨进程导入互斥锁名（fcntl 后端的锁目录 = LOCAL_INCOMING_DIR.parent，默认 BASE_DIR/data）
IMPORT_LOCK_NAME = _get("IMPORT_LOCK_NAME", "import.lock")
# 互斥后端：fcntl（同宿主机内核 + 共享 bind mount）/ mysql（GET_LOCK 会话级锁，支持多主机）
IMPORT_LOCK_BACKEND = _get("IMPORT_LOCK_BACKEND", "fcntl").strip().lower()

# ---------------------------------------------------------------- 保留策略
RETENTION_DAYS = _get("RETENTION_DAYS", 183, int)   # 半年
KEEP_LOCAL_FILES_DAYS = _get("KEEP_LOCAL_FILES_DAYS", 7, int)

# ---------------------------------------------------------------- 调度窗口 / 轮询
WINDOW_START = _get("WINDOW_START", "08:35")
WINDOW_END = _get("WINDOW_END", "10:00")
POLL_INTERVAL_SECONDS = _get("POLL_INTERVAL_SECONDS", 15, int)
IDLE_POLL_INTERVAL_SECONDS = _get("IDLE_POLL_INTERVAL_SECONDS", 300, int)
# 0 = 由窗口长度与间隔自动推导；显式给正数可覆盖（用于特殊压测）
POLL_MAX_ATTEMPTS = _get("POLL_MAX_ATTEMPTS", 0, int)

# (size, mtime) 连续不变次数；单次探测（历史补导 / --no-poll）自动降为 1
STABLE_CHECKS = _get("STABLE_CHECKS", 2, int)
MIN_FILE_SIZE_BYTES = _get("MIN_FILE_SIZE_BYTES", 1_048_576, int)
DOWNLOAD_RETRIES = _get("DOWNLOAD_RETRIES", 3, int)

_HHMM = re.compile(r"^\d{2}:\d{2}$")


def _parse_hhmm(key: str, value: str) -> time:
    if not _HHMM.fullmatch(value):
        raise ConfigurationError(f"{key}={value!r} 非法，必须是两位 HH:MM（24 小时制）")
    try:
        return time(int(value[:2]), int(value[3:]))
    except ValueError as exc:
        raise ConfigurationError(f"{key}={value!r} 不是有效时刻") from exc


def window_start_time() -> time:
    return _parse_hhmm("WINDOW_START", WINDOW_START)


def window_end_time() -> time:
    return _parse_hhmm("WINDOW_END", WINDOW_END)


def poll_max_attempts() -> int:
    """窗口内最多探测次数；0 表示自动推导，改窗口/间隔无需同步改数字。"""
    if POLL_MAX_ATTEMPTS > 0:
        return POLL_MAX_ATTEMPTS
    start = datetime.combine(date.min, window_start_time())
    end = datetime.combine(date.min, window_end_time())
    span = (end - start).total_seconds()
    return max(1, int(span // max(POLL_INTERVAL_SECONDS, 1)) + 2)


def query_queue_size() -> int:
    """查询执行器的排队位容量；0 表示按 worker 数与单次请求上限自动推导。

    与 QUERY_WORKERS 相加才是完整在途容量（由非阻塞信号量抢占，不是有界 Queue）。
    默认推导必须覆盖 MAX_PHONE_NUMBERS：否则一次合法批量请求在 pydantic 放行后
    必然在第 MAX_PHONE_NUMBERS - 容量 + 1 次提交撞 QueryBusy，且先提交的 Future
    已被丢弃却仍在后台跑。
    """
    if QUERY_QUEUE_SIZE > 0:
        return QUERY_QUEUE_SIZE
    return max(QUERY_WORKERS * 4, MAX_PHONE_NUMBERS - QUERY_WORKERS, 1)


def business_target_date() -> date:
    """本轮调度优先处理的「目标文件日期」= 生成日 + IMPORT_DATE_OFFSET_DAYS。"""
    return today() + timedelta(days=IMPORT_DATE_OFFSET_DAYS)


def is_poll_target(call_date: date) -> bool:
    """全链路唯一「是否允许窗口轮询」判定：仅目标日，其余一律单次立即探测。

    window_bounds() / in_window() / probe_target_now() 复用它做时段判定；
    在探测链路上，唯一入口判定点是 sftp_import.wait_for_remote_ready()。
    调用方只传 poll 意图，不得自行再判一次，避免历史补导被误带上窗口轮询。
    """
    return call_date == business_target_date()


def window_bounds(call_date: date) -> tuple[datetime, datetime] | None:
    """目标文件日期对应的一次生成窗口（aware）；历史补导返回 None。

    窗口落在「生成日」(today) 的 HH:MM，而非文件日期那一天。
    """
    if not is_poll_target(call_date):
        return None
    gen_day = today()
    return (datetime.combine(gen_day, window_start_time(), tzinfo=APP_TZ),
            datetime.combine(gen_day, window_end_time(), tzinfo=APP_TZ))


def in_window(call_date: date, now_dt: datetime | None = None) -> bool:
    """当前是否应高频探测：历史补导不限窗口，未来日期一律不在窗口。"""
    if call_date > business_target_date():
        return False
    bounds = window_bounds(call_date)
    if bounds is None:
        return True
    now_dt = now_dt or now()
    if now_dt.tzinfo is None:  # 传入 naive 时刻时按业务时区解释
        now_dt = now_dt.replace(tzinfo=APP_TZ)
    return bounds[0] <= now_dt <= bounds[1]


def probe_target_now(call_date: date, now_dt: datetime | None = None) -> bool:
    """目标日是否已进入「可探测」时段 —— 全链路唯一的时段判定。

    与 in_window() 的区别：in_window 只描述窗口内的高频探测；本函数覆盖
    「窗口开始之后」的全部时段，**窗口结束后仍返回 True**，让 daemon 以低频
    单次探测继续覆盖上游延迟产出（漏导自愈）。窗口开始前返回 False：
    daemon 把目标日从本轮目标中剔除（只补历史缺口），wait_for_remote_ready
    也据此直接返回未就绪而不做无谓探测，两处共用同一判定。
    历史补导的 window_bounds 为 None，一律允许；就绪等待在导入锁外。
    """
    bounds = window_bounds(call_date)
    if bounds is None:
        return True
    now_dt = now_dt or now()
    if now_dt.tzinfo is None:  # 传入 naive 时刻时按业务时区解释
        now_dt = now_dt.replace(tzinfo=APP_TZ)
    return now_dt >= bounds[0]


# ---------------------------------------------------------------- API
API_HOST = _get("API_HOST", "0.0.0.0")
API_PORT = _get("API_PORT", 23456, int)
MAX_PHONE_NUMBERS = _get("MAX_PHONE_NUMBERS", 100, int)

# ---------------------------------------------------------------- 流水号日期
SERIAL_DATE_LEN = 8
SERIAL_PAD_LEN = _get("SERIAL_PAD_LEN", 24, int)
# 字段长度上限，用于导入前显式校验（避免 INSERT IGNORE 把截断/超长静默吞掉）
PHONE_MAX_LEN = 20
SERIAL_MAX_LEN = 64


def serial_date_str(call_date: date) -> str:
    return f"{call_date:%Y%m%d}"


def serial_cutoff(call_date: date) -> str:
    """半年清理的范围上界：日期串 + 足够多的 '0'。

    必须与 LEFT(call_serial,8) < 日期串 双条件配合，否则 cutoff 当天且后缀
    全 0 的长流水号会被误删。仅作清理「上界」；推进后的水位「下界」用
    serial_date_str() 的 8 位日期串，不能复用本补零阈值。
    """
    return serial_date_str(call_date) + "0" * SERIAL_PAD_LEN


@lru_cache(maxsize=4096)
def _parse_serial_date(s: str) -> str | None:
    """解析 8 位日期串；缓存键只有 YYYYMMDD 有限集合，命中率接近 100%。"""
    if len(s) != SERIAL_DATE_LEN or not s.isdigit():
        return None
    try:
        datetime.strptime(s, "%Y%m%d")
    except ValueError:
        return None
    return s


def serial_date_of(call_serial: str) -> str | None:
    """取流水号前 8 位日期串；不合法返回 None。导入时用于剔除脏行。

    日期前缀只有有限的 YYYYMMDD 集合，按前缀缓存解析结果，每个日期串只解析一次；
    150 万行文件下把日期校验压到常量级开销，同时保持逐行显式校验语义。
    """
    return _parse_serial_date((call_serial or "")[:SERIAL_DATE_LEN])


def shard_of(phone_number: str) -> int:
    """按手机号取模分表；纯数字直接取模，异常号码回退 crc32，保证分布均匀。"""
    s = (phone_number or "").strip()
    if s.isdigit():
        return int(s) % SHARD_COUNT
    return zlib.crc32(s.encode("utf-8")) % SHARD_COUNT


def table_name(shard: int) -> str:
    return f"{TABLE_PREFIX}{shard:0{SHARD_WIDTH}d}"


def table_of(phone_number: str) -> str:
    return table_name(shard_of(phone_number))


def remote_file_name(call_date: date) -> str:
    """F09297{YYYYMMDD}000000.csv"""
    return f"{FILE_PREFIX}{call_date:%Y%m%d}{FILE_MIDDLE}{FILE_EXT}"


def call_date_from_name(file_name: str) -> date | None:
    """从文件名反解 call_date；不符合规则返回 None。"""
    prefix = f"{FILE_PREFIX}"
    suffix = f"{FILE_MIDDLE}{FILE_EXT}"
    if not (file_name.startswith(prefix) and file_name.endswith(suffix)):
        return None
    body = file_name[len(prefix):-len(suffix)]
    if len(body) != 8 or not body.isdigit():
        return None
    try:
        return datetime.strptime(body, "%Y%m%d").date()
    except ValueError:
        return None


# ---------------------------------------------------------------- 启动期一致性校验
def _require_runtime(problems: list[str]) -> None:
    """API 与 CLI 共有的运行必需约束。"""
    def require(ok: bool, msg: str) -> None:
        if not ok:
            problems.append(msg)

    missing = [k for k in REQUIRED_DEPLOY_KEYS if k not in ENV_INJECTED]
    if missing:
        problems.append(
            "以下部署连接参数未由 --env-file 注入（禁止静默回落内置默认值）: "
            + ", ".join(missing))
    require(POOL_SIZE > 0, "POOL_SIZE 必须大于 0")
    require(0 < QUERY_WORKERS <= POOL_SIZE,
            f"QUERY_WORKERS={QUERY_WORKERS} 必须在 1~POOL_SIZE({POOL_SIZE}) 之间")
    require(SHARD_COUNT > 0, "SHARD_COUNT 必须大于 0")
    require(MAX_PHONE_NUMBERS > 0, "MAX_PHONE_NUMBERS 必须大于 0")
    require(QUERY_TIMEOUT_SECONDS > 0, "QUERY_TIMEOUT_SECONDS 必须大于 0")
    require(QUERY_QUEUE_SIZE >= 0, "QUERY_QUEUE_SIZE 必须 >= 0（0=自动推导）")
    cap = QUERY_WORKERS + query_queue_size()
    require(MAX_PHONE_NUMBERS <= cap,
            f"MAX_PHONE_NUMBERS={MAX_PHONE_NUMBERS} 必须 <= 在途容量 {cap}"
            f"（QUERY_WORKERS={QUERY_WORKERS} + 排队位={query_queue_size()}），"
            "否则合法批量请求会在 pydantic 放行后必然被 QueryBusy 拒成 503")
    require(MYSQL_CONNECT_TIMEOUT > 0, "MYSQL_CONNECT_TIMEOUT 必须大于 0")
    require(MYSQL_READ_TIMEOUT > 0, "MYSQL_READ_TIMEOUT 必须大于 0")
    require(MYSQL_WRITE_TIMEOUT > 0, "MYSQL_WRITE_TIMEOUT 必须大于 0")
    for name, value in (("MYSQL_CONNECT_TIMEOUT", MYSQL_CONNECT_TIMEOUT),
                        ("MYSQL_READ_TIMEOUT", MYSQL_READ_TIMEOUT),
                        ("MYSQL_WRITE_TIMEOUT", MYSQL_WRITE_TIMEOUT)):
        require(value <= QUERY_TIMEOUT_SECONDS,
                f"{name}={value} 必须 <= "
                f"QUERY_TIMEOUT_SECONDS={QUERY_TIMEOUT_SECONDS}，"
                "否则连接级超时兜不住 wait_for 取消后仍挂住的线程")


def _raise(problems: list[str]) -> None:
    if problems:
        raise ConfigurationError("配置校验未通过：\n  - " + "\n  - ".join(problems))


def validate_runtime() -> list[str]:
    """运行时校验：连接必需项 + 通用容量约束。API / CLI 启动路径都调用。"""
    problems: list[str] = []
    _require_runtime(problems)
    _raise(problems)
    return [
        f"时区={APP_TIMEZONE}（唯一时钟入口 config.now/today/now_naive/wall_timestamp）",
        f"部署连接参数已注入 {len(REQUIRED_DEPLOY_KEYS)} 项",
        f"分表={SHARD_COUNT} 张，连接池={POOL_SIZE}，查询并发={QUERY_WORKERS}，"
        f"查询排队位={query_queue_size()}（在途容量={QUERY_WORKERS + query_queue_size()}，"
        f"单次请求上限={MAX_PHONE_NUMBERS}），"
        f"连接超时={MYSQL_CONNECT_TIMEOUT}/{MYSQL_READ_TIMEOUT}/{MYSQL_WRITE_TIMEOUT}s",
        f"BASE_DIR={BASE_DIR}（挂卷部署下恒为 /app）",
    ]


def validate() -> list[str]:
    """导入侧全量校验 = validate_runtime() + 窗口/水位/僵死约束；仅 CLI 调用。

    导入窗口写错不该连带拖垮只提供查询的 FastAPI 进程，因此 API 不调用本函数。
    """
    runtime_lines = validate_runtime()  # 运行时必需项先收敛，失败即抛出
    problems: list[str] = []

    def require(ok: bool, msg: str) -> None:
        if not ok:
            problems.append(msg)

    try:
        start, end = window_start_time(), window_end_time()
        require(start < end, f"WINDOW_START={WINDOW_START} 必须早于 WINDOW_END={WINDOW_END}")
    except ConfigurationError as exc:
        problems.append(str(exc))

    require(POLL_INTERVAL_SECONDS > 0, "POLL_INTERVAL_SECONDS 必须大于 0")
    require(IDLE_POLL_INTERVAL_SECONDS > 0, "IDLE_POLL_INTERVAL_SECONDS 必须大于 0")
    require(STABLE_CHECKS >= 1, "STABLE_CHECKS 必须 >= 1")
    require(DOWNLOAD_RETRIES >= 1, "DOWNLOAD_RETRIES 必须 >= 1")
    require(BATCH_SIZE > 0, "BATCH_SIZE 必须大于 0")
    require(MAX_BUFFERED_ROWS > 0, "MAX_BUFFERED_ROWS 必须大于 0")
    require(MIN_IMPORT_ROWS > 0, "MIN_IMPORT_ROWS 必须大于 0（0 会让空文件被判成功）")
    require(BATCH_SIZE * SHARD_COUNT <= MAX_BUFFERED_ROWS,
            f"BATCH_SIZE*SHARD_COUNT={BATCH_SIZE * SHARD_COUNT} 超过 "
            f"MAX_BUFFERED_ROWS={MAX_BUFFERED_ROWS}，导入峰值驻留过大")
    require(DELETE_BATCH_SIZE > 0, "DELETE_BATCH_SIZE 必须大于 0")
    require(SERIAL_PAD_LEN > 0, "SERIAL_PAD_LEN 必须大于 0")
    require(CATCHUP_DAYS > 0, "CATCHUP_DAYS 必须大于 0")
    require(MAX_TARGETS_PER_ROUND >= CATCHUP_DAYS + 1,
            f"MAX_TARGETS_PER_ROUND={MAX_TARGETS_PER_ROUND} 必须 >= "
            f"CATCHUP_DAYS+1={CATCHUP_DAYS + 1}，否则单轮截断会让水位里较早的"
            "日期（尤其长期 not_ready）永久占满名额、后续日期饥饿")
    require(abs(IMPORT_DATE_OFFSET_DAYS) <= CATCHUP_DAYS,
            "IMPORT_DATE_OFFSET_DAYS 的绝对值不能超过 CATCHUP_DAYS（目标日须落在水位内）")
    require(RETENTION_DAYS > 0, "RETENTION_DAYS 必须大于 0")
    require(KEEP_LOCAL_FILES_DAYS > 0, "KEEP_LOCAL_FILES_DAYS 必须大于 0")
    require(MAX_IMPORT_ATTEMPTS >= 1, "MAX_IMPORT_ATTEMPTS 必须 >= 1")
    require(ATTEMPT_COOLDOWN_SECONDS > 0, "ATTEMPT_COOLDOWN_SECONDS 必须 > 0")
    require(IMPORT_LOCK_BACKEND in ("fcntl", "mysql"),
            f"IMPORT_LOCK_BACKEND={IMPORT_LOCK_BACKEND!r} 必须是 fcntl 或 mysql")

    # 僵死阈值必须大于「最长一次导入」的保守估计，否则清理会把仍存活的
    # running 复位 failed 并累加 attempts，与跨进程文件锁互斥语义打架。
    longest_import = poll_max_attempts() * max(POLL_INTERVAL_SECONDS, 1) + 600
    require(STALE_RUNNING_SECONDS > longest_import,
            f"STALE_RUNNING_SECONDS={STALE_RUNNING_SECONDS} 应大于最长导入估计 "
            f"{longest_import}s（窗口轮询 + 下载/入库余量），否则僵死复位会误伤存活导入")

    _raise(problems)
    return runtime_lines + [
        f"生成窗口={WINDOW_START}~{WINDOW_END}，轮询间隔={POLL_INTERVAL_SECONDS}s，"
        f"最多探测={poll_max_attempts()} 次",
        f"目标日偏移={IMPORT_DATE_OFFSET_DAYS}，补导水位={CATCHUP_DAYS} 天，"
        f"单轮目标上限={MAX_TARGETS_PER_ROUND}",
        f"单片缓冲={BATCH_SIZE} 行，峰值驻留≈{BATCH_SIZE * SHARD_COUNT} 行元组"
        f"（上限 MAX_BUFFERED_ROWS={MAX_BUFFERED_ROWS}），"
        f"有效行数下限={MIN_IMPORT_ROWS}",
        f"保留={RETENTION_DAYS} 天，本地归档={KEEP_LOCAL_FILES_DAYS} 天，"
        f"僵死阈值={STALE_RUNNING_SECONDS}s，触顶冷却={ATTEMPT_COOLDOWN_SECONDS}s，"
        f"导入锁后端={IMPORT_LOCK_BACKEND}",
    ]
