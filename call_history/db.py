"""
MySQL 8.0 访问层：建表（按手机号分表）、批量写入、查询、清理与运维状态。

分表规则：shard = int(phone_number) % SHARD_COUNT，表名 call_record_XX。
查询永远只落到单张分片，避免全库扫描。

并发只有一层：query_serials() 用显式 ThreadPoolExecutor(QUERY_WORKERS) 限流，
直接交给 API 层 await；不依赖 asyncio 默认执行器的「cpu+4」上限。
在途任务容量 = worker 数 + query_queue_size() 个排队位，由非阻塞信号量抢占，
满载抛 QueryBusy（API 返回 503），绝不阻塞事件循环；
连接级 read/write/connect timeout 保证 wait_for 取消后遗留的线程能自行释放。
"""
from __future__ import annotations

import asyncio
import logging
import queue
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import date, datetime, timedelta

import pymysql
from dbutils.pooled_db import PooledDB

from . import config

logger = logging.getLogger(__name__)

_pool: PooledDB | None = None
_pool_lock = threading.Lock()


def get_pool() -> PooledDB:
    """双重检查锁，避免首请求并发建出两个池（其一泄漏）。"""
    global _pool
    if _pool is None:
        with _pool_lock:
            if _pool is None:
                _pool = PooledDB(
                    creator=pymysql,
                    mincached=1,
                    maxcached=config.POOL_SIZE,
                    maxconnections=config.POOL_SIZE * 2,
                    blocking=True,
                    ping=1,  # 每次取连接先 ping，应对 MySQL wait_timeout 断连
                    host=config.MYSQL_HOST,
                    port=config.MYSQL_PORT,
                    user=config.MYSQL_USER,
                    password=config.MYSQL_PASSWORD,
                    database=config.MYSQL_DB,
                    charset=config.MYSQL_CHARSET,
                    connect_timeout=config.MYSQL_CONNECT_TIMEOUT,
                    read_timeout=config.MYSQL_READ_TIMEOUT,
                    write_timeout=config.MYSQL_WRITE_TIMEOUT,
                    autocommit=False,
                )
    return _pool


@contextmanager
def connection():
    conn = get_pool().connection()
    try:
        yield conn
    finally:
        conn.close()  # 归还连接池，并非真正断开


SHARD_DDL = """
CREATE TABLE IF NOT EXISTS `{table}` (
  `id`            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  `phone_number`  VARCHAR({phone_len})     NOT NULL,
  `call_serial`   VARCHAR({serial_len})     NOT NULL COMMENT '通话流水号，前 8 位为 YYYYMMDD',
  PRIMARY KEY (`id`),
  -- 同一号码 + 同一流水号全局只存一份；同时就是查询的覆盖索引：
  -- WHERE phone_number=? ORDER BY call_serial DESC LIMIT ? 反向扫这一段即可
  UNIQUE KEY `uk_phone_serial` (`phone_number`, `call_serial`),
  -- 供清理按流水号日期前缀做范围 DELETE / ORDER BY
  KEY `idx_serial` (`call_serial`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
"""

IMPORT_LOG_DDL = """
CREATE TABLE IF NOT EXISTS `import_log` (
  `file_name`   VARCHAR(128) NOT NULL,
  `call_date`   DATE         NOT NULL,
  `status`      VARCHAR(16)  NOT NULL COMMENT 'running/done/failed/not_ready',
  `row_count`   BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '有效解析行数（含唯一键去重被忽略的行；实际新增见导入日志）',
  `error`       TEXT         NULL,
  `attempts`    INT UNSIGNED NOT NULL DEFAULT 0 COMMENT '连续失败次数，成功后清零',
  `started_at`  DATETIME     NOT NULL,
  `finished_at` DATETIME     NULL,
  PRIMARY KEY (`file_name`),
  KEY `idx_call_date` (`call_date`),
  KEY `idx_status_started` (`status`, `started_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""

# 清理闭环的唯一状态锚点：单行，既做「每天一次」的跨进程抢占，也做可观测数据源。
# 放在 DB 而非进程内存 / 文件，容器重启、多副本、编排漏跑都不会重复或漏跑清理。
OPS_LOG_DDL = """
CREATE TABLE IF NOT EXISTS `ops_log` (
  `id`                    TINYINT UNSIGNED NOT NULL,
  `last_cleanup_date`     DATE         NULL,
  `last_cleanup_cutoff`   DATE         NULL COMMENT '上次成功清理到的过期水位；未推进即可跳过 100 表扫描',
  `cleanup_started_at`    DATETIME     NULL,
  `last_cleanup_at`       DATETIME     NULL,
  `last_cleanup_deleted`  BIGINT UNSIGNED NOT NULL DEFAULT 0,
  `last_cleanup_removed`  INT UNSIGNED NOT NULL DEFAULT 0,
  `last_cleanup_stale`    INT UNSIGNED NOT NULL DEFAULT 0 COMMENT '最近一轮清理线程复位的僵死 running 条数',
  `last_cleanup_seconds`  INT UNSIGNED NOT NULL DEFAULT 0,
  `last_cleanup_error`    VARCHAR(512) NULL COMMENT 'NULL=成功；running=进行中；其余为错误',
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""


def init_schema() -> None:
    """幂等创建全部分表 + 导入日志表 + 运维状态表；数据库本身需提前 CREATE DATABASE。"""
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute(IMPORT_LOG_DDL)
            cur.execute(OPS_LOG_DDL)
            cur.execute("INSERT IGNORE INTO `ops_log` (`id`) VALUES (1)")
            for shard in range(config.SHARD_COUNT):
                # 字段长度与导入前 _valid_row 的校验常量同源，避免 DDL 变长后
                # INSERT IGNORE 静默吞掉截断数据。
                cur.execute(SHARD_DDL.format(
                    table=config.table_name(shard),
                    phone_len=config.PHONE_MAX_LEN,
                    serial_len=config.SERIAL_MAX_LEN,
                ))
        conn.commit()
    logger.info("已创建 %d 张分表、import_log 与 ops_log", config.SHARD_COUNT)


# ------------------------------------------------------------------ 导入日志
def import_done(conn, file_name: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT `status` FROM `import_log` WHERE `file_name`=%s", (file_name,))
        row = cur.fetchone()
    return bool(row and row[0] == "done")


def mark_start(conn, file_name: str, call_date: date) -> bool:
    """标记 running，返回是否拿到执行权（CAS：done 时整行不动）。"""
    wall = config.now_naive()
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO `import_log`
               (`file_name`,`call_date`,`status`,`row_count`,`error`,`started_at`)
               VALUES (%s,%s,'running',0,NULL,%s)
               ON DUPLICATE KEY UPDATE
                 `error`=IF(`status`='done',`error`,NULL),
                 `started_at`=IF(`status`='done',`started_at`,%s),
                 `finished_at`=IF(`status`='done',`finished_at`,NULL),
                 `status`=IF(`status`='done','done','running')""",
            (file_name, call_date, wall, wall),
        )
    conn.commit()
    with conn.cursor() as cur:
        cur.execute("SELECT `status` FROM `import_log` WHERE `file_name`=%s", (file_name,))
        row = cur.fetchone()
    return bool(row and row[0] == "running")


def mark_done(conn, file_name: str, row_count: int) -> None:
    """running -> done；清零 attempts，使「连续失败次数」名实相符。"""
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE `import_log` SET `status`='done',`row_count`=%s,"
            "`finished_at`=%s,`error`=NULL,`attempts`=0 "
            "WHERE `file_name`=%s AND `status`<>'done'",
            (row_count, config.now_naive(), file_name),
        )
    conn.commit()


def mark_not_ready(conn, file_name: str, error: str) -> None:
    """running -> not_ready：上游未产出/未到窗口，属正常等待而非失败。

    不递增 attempts，保证补导水位不会因「每 5 分钟等一次」在 25 分钟后被判废；
    pending_dates 仍把 not_ready 视为需尝试，下一轮正常重试。
    """
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE `import_log` SET `status`='not_ready',`error`=%s,`finished_at`=%s "
            "WHERE `file_name`=%s AND `status`='running'",
            (error[:4000], config.now_naive(), file_name),
        )
    conn.commit()


def mark_failed(conn, file_name: str, error: str) -> None:
    """只允许 running -> failed，绝不覆盖 done；累计连续失败次数供水位判废。"""
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE `import_log` SET `status`='failed',`error`=%s,`finished_at`=%s,"
            "`attempts`=`attempts`+1 WHERE `file_name`=%s AND `status`='running'",
            (error[:4000], config.now_naive(), file_name),
        )
    conn.commit()


def reset_stale_running() -> int:
    """把僵死进程留下的 running 复位为 failed，让补导水位能重新覆盖该日期。"""
    wall = config.now_naive()
    cutoff = wall - timedelta(seconds=config.STALE_RUNNING_SECONDS)
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE `import_log` SET `status`='failed',`error`='stale running',"
                "`attempts`=`attempts`+1,`finished_at`=%s WHERE `status`='running' "
                "AND `started_at` < %s",
                (wall, cutoff),
            )
            affected = cur.rowcount
        conn.commit()
    if affected:
        logger.warning("复位僵死 running 记录 %d 条", affected)
    return max(affected, 0)


def pending_dates(since: date, until: date, max_attempts: int | None = None) -> list[date]:
    """返回 [since, until] 内「仍需尝试」的日期，即补导水位。

    顺序即优先级：从未尝试过 > 最久未尝试 > 最近尝试过（同优先级按日期升序）。
    这样长期 not_ready / failed 的日期即使每轮都被重试，也不会永久占满
    MAX_TARGETS_PER_ROUND 名额把后面的日期饿死。

    - 有 done 记录的日期视为完成；
    - not_ready（正常等待上游）始终留在水位，不累加 attempts；
    - 其余按 import_log.attempts 判废：连续「真失败」达到上限的日期暂时退出水位；
    - 触顶日期的 finished_at 超过 ATTEMPT_COOLDOWN_SECONDS 后重新纳入（时间衰减退避）：
      SFTP 断连等短时故障打满 attempts 后，故障恢复可自动补回，不必人工 --date 逐日补；
      每次重试失败都会刷新 finished_at，形成「每冷却一轮重试一次」的节奏。
    - 数据源是 import_log 而非进程内存，容器重启 / 编排漏跑仍能回填。
    """
    cap = config.MAX_IMPORT_ATTEMPTS if max_attempts is None else max(max_attempts, 1)
    wall = config.now_naive()
    cooldown_before = wall - timedelta(seconds=config.ATTEMPT_COOLDOWN_SECONDS)
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT `call_date`,`status`,`attempts`,`started_at`,`finished_at` "
                "FROM `import_log` WHERE `call_date` BETWEEN %s AND %s",
                (since, until),
            )
            rows = cur.fetchall()

    # 同一天理论上只有一行（file_name 唯一），仍按最坏情况聚合
    state: dict[date, tuple[str, int, datetime | None, datetime | None]] = {}
    for row in rows:
        day, status, attempts = row[0], row[1], int(row[2] or 0)
        started = row[3] if len(row) > 3 else None  # 兼容只返回 3 列的桩
        finished = row[4] if len(row) > 4 else None
        day = day.date() if isinstance(day, datetime) else day
        if status == "done":
            state[day] = ("done", attempts, started, finished)
        elif state.get(day, (None, -1, None, None))[0] != "done":
            if attempts > state.get(day, (None, -1, None, None))[1]:
                state[day] = (status, attempts, started, finished)

    def cooled_down(finished) -> bool:
        """触顶记录是否已过冷却期；无 finished_at 时不放行（保持既有判废语义）。"""
        if not isinstance(finished, datetime):
            return False
        if finished.tzinfo is not None:
            finished = finished.replace(tzinfo=None)
        return finished <= cooldown_before

    result: list[date] = []
    day = since
    while day <= until:
        status, attempts, _started, finished = state.get(day, (None, 0, None, None))
        if status != "done" and (attempts < cap or cooled_down(finished)):
            result.append(day)
        elif status != "done":
            logger.warning(
                "补导水位冷却跳过 %s：连续失败 %d 次已达上限 %d，"
                "%ds 后自动重试，也可用 --date 手工重试",
                day, attempts, cap, config.ATTEMPT_COOLDOWN_SECONDS,
            )
        day += timedelta(days=1)

    def priority(day: date):
        _status, _attempts, started, _finished = state.get(day, (None, 0, None, None))
        if started is None:
            return (0, datetime.min, day)
        if isinstance(started, datetime):
            started = started.replace(tzinfo=None)
        elif not isinstance(started, datetime):
            started = datetime.min
        return (1, started, day)

    result.sort(key=priority)
    return result


def ping() -> None:
    """健康检查：确认到 MySQL 的连接可用。"""
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")


# ------------------------------------------------------------------ 查询
def query_one(phone: str) -> tuple[str, list[str]]:
    """单号码查询（同步），供 query_serials 在线程池里并发调用。"""
    table = config.table_of(phone)
    limit_sql = f" LIMIT {int(config.QUERY_LIMIT)}" if config.QUERY_LIMIT > 0 else ""
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT `call_serial` FROM `{table}` "
                f"WHERE `phone_number`=%s ORDER BY `call_serial` DESC{limit_sql}",
                (phone,),
            )
            return phone, [row[0] for row in cur.fetchall()]


class QueryBusy(RuntimeError):
    """查询在途容量已满：非阻塞明确拒绝，避免 504 之后继续堆积线程任务。"""


class _BoundedExecutor(ThreadPoolExecutor):
    """限制「在途任务数」= worker 数 + 排队容量，且满载非阻塞拒绝。

    ThreadPoolExecutor.submit() 对默认队列是阻塞式 put，而 run_in_executor
    恰在事件循环线程里调用 submit；若把 _work_queue 换成有界 Queue，过载时
    会卡住事件循环，把 wait_for 超时、healthz 探针与全部并发请求一起拖死，
    且 concurrent.futures.thread 的退出钩子也会在 q.put(None) 上卡住不放进程。
    因此这里保留基类无界队列，改用非阻塞信号量在 submit 之前抢占名额：
    满则抛 queue.Full，由 query_serials 转成 QueryBusy；名额在 Future 完成
    （含异常/取消）时释放，wait_for 取消后遗留的线程任务不会永久占名额。
    信号量同时保证无界队列的实际长度不超过 _capacity。
    """
    def __init__(self, max_workers: int, queue_size: int):
        super().__init__(max_workers=max_workers,
                         thread_name_prefix="call_history-query")
        self._queue_size = max(1, queue_size)
        self._capacity = max_workers + self._queue_size
        self._slots = threading.BoundedSemaphore(self._capacity)

    def submit(self, fn, /, *args, **kwargs):
        if not self._slots.acquire(blocking=False):
            raise queue.Full()
        try:
            future = super().submit(fn, *args, **kwargs)
        except BaseException:
            self._slots.release()
            raise
        future.add_done_callback(lambda _f: self._slots.release())
        return future


_QUERY_EXECUTOR: ThreadPoolExecutor | None = None
_executor_lock = threading.Lock()


def get_query_executor() -> ThreadPoolExecutor:
    """显式执行器：并发度恰为 QUERY_WORKERS，与连接池容量对齐。

    在途容量另有非阻塞名额限制（见 _BoundedExecutor）。按需懒加载一次，
    双重检查锁避免并发建池；不使用 asyncio 默认执行器，其 worker 上限由
    CPU 核数推导，无法保证与 POOL_SIZE 匹配。
    """
    global _QUERY_EXECUTOR
    if _QUERY_EXECUTOR is None:
        with _executor_lock:
            if _QUERY_EXECUTOR is None:
                _QUERY_EXECUTOR = _BoundedExecutor(
                    max_workers=max(min(config.QUERY_WORKERS, config.POOL_SIZE), 1),
                    queue_size=config.query_queue_size(),
                )
    return _QUERY_EXECUTOR


async def query_serials(phones: list[str]) -> dict[str, list[str]]:
    """返回 {手机号: [流水号, ...]}，按 call_serial 倒序（由新到旧）。

    唯一键 uk_phone_serial(phone_number, call_serial) 是覆盖索引：
    WHERE phone_number=? ORDER BY call_serial DESC 反向范围扫描，不回表、不 filesort。
    并发度由显式执行器 worker 数单层限流。
    """
    uniq = list(dict.fromkeys(p for p in (x.strip() for x in phones) if p))
    result: dict[str, list[str]] = {p: [] for p in uniq}
    if not uniq:
        return result

    executor = get_query_executor()
    loop = asyncio.get_running_loop()
    futures: list[asyncio.Future] = []
    try:
        for phone in uniq:
            futures.append(loop.run_in_executor(executor, query_one, phone))
    except queue.Full as exc:
        # 列表推导会把已提交的 Future 全丢掉：它们仍会在后台执行并占连接/线程。
        # 显式 cancel 收尾（排队中的可阻止提交，已在跑的由连接级超时兜底释放）。
        for future in futures:
            future.cancel()
        raise QueryBusy(
            f"查询在途容量已满（worker={config.QUERY_WORKERS}，"
            f"排队位={config.query_queue_size()}）") from exc
    try:
        rows = await asyncio.gather(*futures)
    except BaseException:
        # gather 某个子任务失败/被取消时，不让其余号码继续在后台空跑。
        for future in futures:
            future.cancel()
        raise
    for phone, serials in rows:
        result[phone] = serials
    return result


# ------------------------------------------------------------------ 清理
def purge_expired(skip_cutoff: date | None = None) -> tuple[int, date]:
    """删除流水号自带日期早于 (今天 - RETENTION_DAYS) 的数据。

    双条件：call_serial < serial_cutoff(cutoff) 走 idx_serial 范围扫描；
    LEFT(call_serial,8) < cutoff日期串 作语义兜底，排除「cutoff 当天但后缀全 0」
    的长流水号被范围条件误删。分批 DELETE 避免大事务/长锁。

    skip_cutoff = ops_log 记录的上次成功水位，同时承担两件事：
      · >= cutoff：无新增过期边界，跳过 100 张表的空扫描；
      · < cutoff：作为范围下界 call_serial >= serial_date_str(skip_cutoff)，
        只扫「上次水位日 → 本次 cutoff」这段新增过期区间，不重复扫已清理区间。
    import_log 老记录删除始终执行（幂等、代价极小），不受水位跳过影响。

    下界只能用 8 位日期串，不能用 serial_cutoff(skip_cutoff)（日期 + 补零）：
    上次清理的语义是 LEFT(call_serial,8) < 上次水位日，留下的正是「水位日当天」
    整组行；水位推进一天后这一组必须整体进入本次扫描区间。补零阈值会把该日
    后缀字典序小于补零串的短流水号排除在外，且后续水位只增不减，这些行将
    永久滞留。上界仍用 serial_cutoff(cutoff) + LEFT 双条件兜底。
    """
    cutoff = config.today() - timedelta(days=config.RETENTION_DAYS)
    threshold = config.serial_cutoff(cutoff)
    cutoff_str = config.serial_date_str(cutoff)
    lower_bound = (config.serial_date_str(skip_cutoff)
                   if skip_cutoff is not None and skip_cutoff < cutoff else None)
    total = 0
    with connection() as conn:
        if skip_cutoff is not None and skip_cutoff >= cutoff:
            logger.info("清理水位未推进（已清理到 %s >= %s），跳过 %d 张表扫描",
                        skip_cutoff, cutoff, config.SHARD_COUNT)
        else:
            range_sql = "`call_serial` >= %s AND `call_serial` < %s" if lower_bound \
                        else "`call_serial` < %s"
            args = ((lower_bound, threshold, cutoff_str) if lower_bound
                    else (threshold, cutoff_str))
            for shard in range(config.SHARD_COUNT):
                table = config.table_name(shard)
                while True:
                    with conn.cursor() as cur:
                        cur.execute(
                            f"DELETE FROM `{table}` WHERE {range_sql} "
                            f"AND LEFT(`call_serial`,{config.SERIAL_DATE_LEN}) < %s "
                            f"ORDER BY `call_serial` LIMIT {config.DELETE_BATCH_SIZE}",
                            args,
                        )
                        affected = cur.rowcount
                    conn.commit()
                    total += max(affected, 0)
                    if affected <= 0:
                        break
        with conn.cursor() as cur:
            cur.execute("DELETE FROM `import_log` WHERE `call_date` < %s", (cutoff,))
        conn.commit()
    logger.info("过期数据清理完成 cutoff=%s threshold=%s lower=%s deleted=%d",
                cutoff, threshold, lower_bound, total)
    return total, cutoff


# ------------------------------------------------------------------ 运维状态（清理闭环 + 导入可观测）
def claim_cleanup_slot(call_date: date, force: bool = False) -> bool:
    """跨进程抢占「某业务日的清理权」，成功返回 True。

    用 ops_log 单行做 CAS：同一天 daemon 与手工 --cleanup 只有一个能执行，
    且上次清理卡在 running 超过 STALE_RUNNING_SECONDS 后允许重新抢占。
    force=True 用于手工强制重跑当天（仍受 running 保护）。
    """
    wall = config.now_naive()
    stale_before = wall - timedelta(seconds=config.STALE_RUNNING_SECONDS)
    # 上次失败后不立即反复扫 100 张表，隔一个低频轮次再自动重试（当日自愈）
    retry_before = wall - timedelta(seconds=max(config.IDLE_POLL_INTERVAL_SECONDS, 60))
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute("INSERT IGNORE INTO `ops_log` (`id`) VALUES (1)")
            cur.execute(
                """UPDATE `ops_log` SET
                     `last_cleanup_date`=%s, `cleanup_started_at`=%s,
                     `last_cleanup_error`='running'
                   WHERE `id`=1
                     AND (`last_cleanup_error` <> 'running'
                          OR `cleanup_started_at` IS NULL
                          OR `cleanup_started_at` < %s)
                     AND (%s OR `last_cleanup_date` IS NULL
                          OR `last_cleanup_date` < %s
                          OR (`last_cleanup_error` IS NOT NULL
                              AND `last_cleanup_error` <> 'running'
                              AND `cleanup_started_at` < %s))""",
                (call_date, wall, stale_before, 1 if force else 0,
                 call_date, retry_before),
            )
            claimed = cur.rowcount
        conn.commit()
    return claimed == 1


def record_cleanup_result(call_date: date, *, deleted: int, removed: int,
                          seconds: int, error: str | None,
                          cutoff: date | None = None) -> None:
    """写回清理结果，作为 /ops/status 与清理水位判定的数据源。

    cutoff 仅在成功时传入；失败用 COALESCE 保留上次水位，避免误跳后续真清理。
    僵死 running 复位由清理线程每低频轮次独立执行，不挂在本槽位上，故这里
    不写 last_cleanup_stale（由 record_stale_reset 单点写入）。
    """
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """UPDATE `ops_log` SET `last_cleanup_at`=%s,
                     `last_cleanup_cutoff`=COALESCE(%s, `last_cleanup_cutoff`),
                     `last_cleanup_deleted`=%s, `last_cleanup_removed`=%s,
                     `last_cleanup_seconds`=%s, `last_cleanup_error`=%s
                   WHERE `id`=1 AND `last_cleanup_date`=%s""",
                (config.now_naive(), cutoff, deleted, removed, seconds,
                 None if error is None else error[:512], call_date),
            )
        conn.commit()


def record_stale_reset(count: int) -> None:
    """写回清理线程本轮复位的僵死 running 条数，供 /ops/status 观测。"""
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute("UPDATE `ops_log` SET `last_cleanup_stale`=%s WHERE `id`=1",
                        (count,))
        conn.commit()


def last_cleanup_cutoff() -> date | None:
    """上次成功清理到的过期水位，供 maintenance 决定是否跳过本次扫描。"""
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT `last_cleanup_cutoff` FROM `ops_log` WHERE `id`=1")
            row = cur.fetchone()
    if not row or row[0] is None:
        return None
    value = row[0]
    return value.date() if isinstance(value, datetime) else value


def cleanup_status() -> dict:
    """只读运维状态，供 API /ops/status 暴露（清理缺跑、耗时膨胀可直接观测）。"""
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT `last_cleanup_date`,`last_cleanup_cutoff`,`cleanup_started_at`,"
                "`last_cleanup_at`,`last_cleanup_deleted`,`last_cleanup_removed`,"
                "`last_cleanup_stale`,`last_cleanup_seconds`,`last_cleanup_error` "
                "FROM `ops_log` WHERE `id`=1"
            )
            row = cur.fetchone()
    if not row:
        return {"state": "never"}
    (day, cutoff, started, finished, deleted, removed, stale, seconds, error) = row
    return {
        "last_cleanup_cutoff": cutoff.isoformat() if hasattr(cutoff, "isoformat") else cutoff,
        "state": ("never" if day is None else
                  "running" if error == "running" else
                  "error" if error else "ok"),
        "last_cleanup_date": day.isoformat() if hasattr(day, "isoformat") else day,
        "cleanup_started_at": started.isoformat(sep=" ") if started else None,
        "last_cleanup_at": finished.isoformat(sep=" ") if finished else None,
        "deleted": int(deleted or 0),
        "removed_local_files": int(removed or 0),
        "reset_stale": int(stale or 0),
        "seconds": int(seconds or 0),
        "error": error,
        "due": day is None or (hasattr(day, "isoformat") and day < config.today()),
        "retention_days": config.RETENTION_DAYS,
    }


def import_status() -> dict:
    """导入侧可观测：状态分布、真失败明细、attempts 触顶与低行数 done。

    import_log 一天一行、保留期外由清理删除，规模很小，故单次 SELECT 后在
    Python 侧聚合，避免复杂 GROUP BY 与 SQL 侧时间函数。供 GET /ops/status
    暴露，使「连接异常连续失败」「重启把日期挤出水位」「0 行被错标 done」
    等静默漏导有发现出口。
    """
    cap = config.MAX_IMPORT_ATTEMPTS
    min_rows = config.MIN_IMPORT_ROWS
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT `file_name`,`call_date`,`status`,`attempts`,`error`,`row_count` "
                "FROM `import_log`"
            )
            rows = cur.fetchall() or []

    states: dict[str, int] = {}
    failures: list[dict] = []
    exhausted: list[dict] = []
    suspicious: list[dict] = []
    for row in rows:
        file_name, day, status, attempts, error = row[:5]
        # 兼容只返回 5 列的桩
        row_count = int(row[5] or 0) if len(row) > 5 else 0
        status = str(status or "unknown")
        states[status] = states.get(status, 0) + 1
        attempts = int(attempts or 0)
        item = {
            "file_name": file_name,
            "call_date": day.isoformat() if hasattr(day, "isoformat") else str(day),
            "attempts": attempts,
            "row_count": row_count,
            "error": error,
        }
        if status == "failed":
            failures.append(item)
        if status != "done" and attempts >= cap:
            exhausted.append(item)
        if status == "done" and row_count < min_rows:
            suspicious.append(item)
    return {
        "states": states,
        "max_import_attempts": cap,
        "min_import_rows": min_rows,
        "exhausted": exhausted[:20],
        "suspicious": suspicious[:20],
        "recent_failures": failures[:20],
    }
