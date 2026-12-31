"""
SFTP 轮询拉取 + 解析入 MySQL。

流程（就绪等待在导入锁外，临界区只做实际写入）：
  1. wait_for_remote_ready() 在**导入锁外**按日期拼出 F09297{YYYYMMDD}000000.csv，
     当天文件在生成窗口内高频轮询远端 stat（大小达标 + size/mtime 连续稳定），
     历史补导单次立即探测；远端 .CHK 文件不读取、不参与就绪判断；
  2. 拿跨进程文件锁，import_log 状态 CAS 置 running，再用就绪签名单次下载到
     本地 .part 并原子改名（不轮询、不持锁等窗口）；
  3. 流式解析 tab 分隔的两列，逐行校验，按分片独立缓冲批量 INSERT IGNORE；
  4. 有效行数达下限、文件归档后写 import_log=done（归档失败会走 mark_failed）。

幂等保证：跨进程文件锁 + import_log 状态 CAS + (phone_number, call_serial) 唯一键。
容器优雅停止：cli 的 SIGTERM handler 调用 request_shutdown()，锁内下载与入库两段
都落 mark_not_ready（不累加 attempts），finally 释放复用会话，不留 running 与 .part；
锁外等待被中断时直接返回未就绪，不写 DB 状态，日期仍留在补导水位。
"""
from __future__ import annotations

import errno
import logging
import os
import shutil
import threading
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path

import paramiko

from . import config, db, file_lock

logger = logging.getLogger(__name__)
__all__ = [
    "RemoteFileNotReady", "ImportLockContended", "ImportInterrupted",
    "ImportDataSuspicious", "assess_remote", "iter_rows",
    "wait_for_remote_ready", "download_daily_file",
    "load_csv_to_mysql", "archive_local_file", "cleanup_local_files",
    "import_file", "close_session", "request_shutdown", "reset_shutdown",
]


class RemoteFileNotReady(Exception):
    """文件还没到 / 还没稳定 / 轮询次数用尽。"""


class ImportLockContended(Exception):
    """另一容器/进程正持有导入锁；区别于「文件未就绪」，供调度层独立退出码。"""


class ImportInterrupted(Exception):
    """收到 SIGTERM/SIGINT，正在进行的导入应尽快收尾退出。"""


class ImportDataSuspicious(Exception):
    """有效行数低于下限：占位文件或上游格式漂移，禁止标 done。"""


_shutdown = threading.Event()


def request_shutdown() -> None:
    _shutdown.set()


def reset_shutdown() -> None:
    _shutdown.clear()


def _check_shutdown() -> None:
    if _shutdown.is_set():
        raise ImportInterrupted("收到终止信号，导入已中止")


def _interruptible_sleep(seconds: float) -> None:
    """可中断等待：SIGTERM 后不必等满轮询间隔才退出。"""
    if _shutdown.wait(max(seconds, 0)):
        raise ImportInterrupted("收到终止信号，等待中止")


def _remote_path(file_name: str) -> str:
    return f"{config.SFTP_REMOTE_DIR.rstrip('/')}/{file_name}"


# ------------------------------------------------------------------ SSH/SFTP 会话
_session_lock = threading.RLock()
_cached_session: tuple | None = None  # (SSHClient, SFTPClient)


def _close_session_tuple(session) -> None:
    for obj in reversed(session):
        try:
            obj.close()
        except Exception:  # noqa: BLE001
            pass


def _drop_session_locked() -> None:
    """调用方已持有 _session_lock；丢弃并关闭缓存连接。"""
    global _cached_session
    old, _cached_session = _cached_session, None
    if old:
        _close_session_tuple(old)


def _session_alive(session) -> bool:
    """窗口外空闲后长连接可能被服务端/防火墙掐断，取用前先探活。"""
    client, sftp = session
    transport = client.get_transport()
    return bool(transport is not None and transport.is_active()
                and sftp.sock is not None and not sftp.sock.closed)


def _new_session():
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    client.connect(
        hostname=config.SFTP_HOST,
        port=config.SFTP_PORT,
        username=config.SFTP_USER,
        password=config.SFTP_PASSWORD,
        timeout=config.SFTP_CONNECT_TIMEOUT,
        allow_agent=False,
        look_for_keys=False,
    )
    return client, client.open_sftp()


def _get_session():
    """复用长连接；关闭复用时每次新建、用完即弃。"""
    global _cached_session
    if not config.SFTP_REUSE_SESSION:
        return _new_session(), True
    with _session_lock:
        if _cached_session is not None and not _session_alive(_cached_session):
            logger.warning("复用的 SSH/SFTP 长连接已失效，重建会话")
            _drop_session_locked()
        if _cached_session is None:
            _cached_session = _new_session()
        return _cached_session, False


def _break_session() -> None:
    """连接异常时丢弃缓存并关闭，下次探测自动重建。"""
    with _session_lock:
        _drop_session_locked()


def close_session() -> None:
    _break_session()


def _close_if_owned(session, owned: bool) -> None:
    if owned:
        _close_session_tuple(session)


def _is_not_found(exc: BaseException) -> bool:
    """仅「远端文件不存在」算未出现；其余 OSError（含断连/socket 错误）不是。"""
    return (getattr(exc, "errno", None) == errno.ENOENT
            or "No such file" in str(exc))


def remote_stat(file_name: str):
    """
    返回 (size, mtime) 或 None（仅文件尚未出现）。

    IOError 就是 OSError，paramiko 在 SSH 通道断开时常抛 OSError 子类；
    若一律吞成「文件尚未出现」，复用的死连接会让整个窗口每 15s 误报一次
    「远端文件尚未出现」。因此只放行 ENOENT，其余异常丢弃缓存并重建一次。
    """
    for attempt in range(2):
        session, owned = _get_session()
        _client, sftp = session
        try:
            try:
                st = sftp.stat(_remote_path(file_name))
                return st.st_size, st.st_mtime
            except IOError as exc:
                if _is_not_found(exc):
                    return None
                raise
        except Exception:  # noqa: BLE001
            _break_session()
            if attempt == 1:
                raise
        finally:
            _close_if_owned(session, owned)
    return None


def _download(file_name: str, expected_size: int, local_final: Path) -> None:
    config.LOCAL_INCOMING_DIR.mkdir(parents=True, exist_ok=True)
    local_part = local_final.with_suffix(local_final.suffix + ".part")
    session, owned = _get_session()
    _client, sftp = session
    try:
        with open(local_part, "wb") as fh:
            sftp.getfo(_remote_path(file_name), fh)
        actual = local_part.stat().st_size
        if actual != expected_size:
            raise IOError(f"下载大小不一致 remote={expected_size} local={actual}: {file_name}")
        os.replace(local_part, local_final)  # 原子落盘
    except Exception:  # noqa: BLE001
        # 失败不留 50MB 级 .part 残留
        local_part.unlink(missing_ok=True)
        _break_session()
        raise
    finally:
        _close_if_owned(session, owned)


def assess_remote(sig) -> tuple[bool, str]:
    """判断远端 stat 是否可下载，返回 (ready, 原因)。"""
    if sig is None:
        return False, "远端文件尚未出现"
    size, _mtime = sig
    if size < config.MIN_FILE_SIZE_BYTES:
        return False, (f"大小 {size}B 小于阈值 {config.MIN_FILE_SIZE_BYTES}B，"
                       "疑似占位文件或尚未写完")
    return True, ""


def wait_for_remote_ready(call_date: date, poll: bool = True) -> tuple[str, tuple[int, int]]:
    """
    导入锁外等待远端文件就绪，返回 (file_name, (size, mtime)) 签名。

    调用方只传「是否希望轮询」的意图；是否真的允许窗口轮询由本函数入口经
    config.is_poll_target() 单点判定（全链路唯一消费方）。目标日且窗口内：
    每 POLL_INTERVAL_SECONDS 探测一次，连续 STABLE_CHECKS 次签名不变即就绪；
    历史补导 / --no-poll / 不在窗口：单次立即探测（attempts=1, required_stable=1）。
    时钟统一取 config.now()（业务时区），窗口边界是 aware datetime。

    这里**不持有导入锁、不写 import_log**：85 分钟的等待窗口绝不能占着跨容器
    互斥锁，否则窗口内手工 --once 补导会一直拿到退出码 75。就绪签名交给
    download_daily_file() 在锁内单次下载，避免依据过期签名继续等待。
    """
    # 入口单点判定：调用方误传 poll=True 时，历史日期也不会进入窗口盲探
    poll = poll and config.is_poll_target(call_date)
    file_name = config.remote_file_name(call_date)
    bounds = config.window_bounds(call_date) if poll else None
    attempts = config.poll_max_attempts() if poll else 1
    required_stable = config.STABLE_CHECKS if poll else 1
    if poll and bounds is None:  # 兜底：目标日但没有窗口边界时也不盲等
        attempts, required_stable = 1, 1
    stable = 0
    last_sig = None

    if bounds:
        start, end = bounds
        if not config.probe_target_now(call_date):
            # 与 daemon 共用同一时段判定：窗口起点前直接返回未就绪，不做无谓
            # 探测；就绪等待本就在导入锁外，不会让手工补导长时间拿 75。
            # 由 daemon 的低频等待驱动下一轮。
            raise RemoteFileNotReady(
                f"{file_name} 未到生成窗口 {start:%H:%M}（{config.APP_TIMEZONE}），本次跳过"
            )
        if config.now() > end:
            # 已过窗口（如手工补跑当天文件）：文件早已写完，直接单次探测即可
            logger.info("[%s] 已过生成窗口 %s，退化为单次立即探测",
                        file_name, end.strftime("%H:%M"))
            bounds, attempts, required_stable = None, 1, 1

    for attempt in range(attempts):
        _check_shutdown()
        if bounds and config.now() > bounds[1]:
            raise RemoteFileNotReady(
                f"{file_name} 超过探测窗口 {bounds[0]:%H:%M}~{bounds[1]:%H:%M}，"
                "请检查上游生成情况或用 --date 手工补导"
            )
        try:
            sig = remote_stat(file_name)
            ready, reason = assess_remote(sig)
            if not ready:
                stable, last_sig = 0, None
                logger.info("[%s] %s (%d/%d)", file_name, reason, attempt + 1, attempts)
            else:
                stable = stable + 1 if sig == last_sig else 1
                last_sig = sig
                logger.info("[%s] 大小=%d mtime=%s 稳定=%d/%d",
                            file_name, sig[0], sig[1], stable, required_stable)
                if stable >= required_stable:
                    return file_name, sig
        except (RemoteFileNotReady, ImportInterrupted):
            raise
        except Exception as exc:  # noqa: BLE001
            # 「文件未就绪」只有两种来源：assess_remote 判定不 ready（正常等待，
            # 由上面的 not ready 分支继续轮询），以及轮询耗尽后抛 RemoteFileNotReady。
            # 断连、认证失败、目录权限等真异常必须原样上抛，由 import_file 的
            # _record_probe_failure 落 mark_failed 并累加 attempts，绝不能伪装成
            # not_ready 让水位无限等待、多日静默漏导还零告警。
            logger.warning("[%s] 探测异常（按真失败上抛，不伪装成文件未就绪）: %s",
                           file_name, exc)
            raise

        if attempt < attempts - 1:
            _interruptible_sleep(config.POLL_INTERVAL_SECONDS)

    raise RemoteFileNotReady(f"{file_name} 在 {attempts} 次轮询内未就绪")


def download_daily_file(call_date: date, poll: bool = True,
                        sig: tuple[int, int] | None = None) -> Path:
    """用就绪签名单次下载，返回本地路径（供 import_file 在导入锁内调用）。

    sig 由 wait_for_remote_ready() 在锁外取得；下载重试耗尽按真失败上抛，
    下次重试由 import_log 状态机驱动，重新观察远端签名。
    sig=None 是兼容单点/离线调用的入口：内部补一次就绪等待，生产链路
    import_file 始终传 sig，不会在临界区内做任何轮询。
    """
    if sig is None:
        _file_name, sig = wait_for_remote_ready(call_date, poll=poll)
    file_name = config.remote_file_name(call_date)
    local_final = config.LOCAL_INCOMING_DIR / file_name
    for retry in range(config.DOWNLOAD_RETRIES):
        if retry:
            # 上游在下载失败期间可能重传/替换文件：重试必须重新观察远端签名，
            # 否则旧 sig[0] 的字节数校验会让后续重试全部失败并误落 failed。
            fresh = remote_stat(file_name)
            ready, reason = assess_remote(fresh)
            if not ready:
                raise RemoteFileNotReady(f"{file_name} 重试前远端签名失效：{reason}")
            sig = fresh
            logger.info("[%s] 第 %d 次下载使用新签名 size=%d mtime=%s",
                        file_name, retry + 1, sig[0], sig[1])
        try:
            _download(file_name, sig[0], local_final)
            logger.info("[%s] 下载完成 -> %s", file_name, local_final)
            return local_final
        except Exception as exc:  # noqa: BLE001
            logger.warning("[%s] 第 %d 次下载失败: %s", file_name, retry + 1, exc)
            if retry == config.DOWNLOAD_RETRIES - 1:
                raise
            _interruptible_sleep(5 * (retry + 1))
    raise RemoteFileNotReady(f"{file_name} 下载重试耗尽")


def iter_rows(path: Path):
    """逐行流式解析，产出 (phone_number, call_serial)；支持 tab / 空白两种分隔。"""
    with open(path, "r", encoding="utf-8", errors="replace", newline="") as fh:
        for line_no, line in enumerate(fh, 1):
            line = line.rstrip("\r\n")
            if not line.strip():
                continue
            parts = line.split("\t")
            if len(parts) < 2:
                parts = line.split()
            if len(parts) < 2:
                logger.warning("%s:%d 列数不足，跳过: %r", path.name, line_no, line[:80])
                continue
            phone, serial = parts[0].strip(), parts[1].strip()
            if not phone or not serial:
                continue
            yield phone, serial


def _valid_row(phone: str, serial: str) -> bool:
    """导入前显式校验，避免 INSERT IGNORE 把截断/脏数据静默吞掉。

    iter_rows 以 errors="replace" 读取，若替换字符落在流水号后缀，仅靠长度与
    前 8 位日期校验会放行；显式拒绝 U+FFFD，保证「脏行显式丢弃」的口径闭合。
    """
    return (len(phone) <= config.PHONE_MAX_LEN
            and len(serial) <= config.SERIAL_MAX_LEN
            and "\ufffd" not in phone and "\ufffd" not in serial
            and config.serial_date_of(serial) is not None)


def load_csv_to_mysql(local_path: Path) -> int:
    """
    流式读文件 -> 按分片独立缓冲 -> 单片达 BATCH_SIZE 才 executemany + commit。

    返回有效行数（写入 import_log.row_count）；脏行只记日志不入库。
    每个分片缓冲到 BATCH_SIZE 才提交，150 万行下约 300 次 executemany。
    """
    buffers: dict[int, list[tuple[str, str]]] = defaultdict(list)
    inserted = 0
    scanned = 0
    invalid = 0

    def flush_shard(conn, cur, shard: int):
        nonlocal inserted
        rows = buffers.pop(shard, [])
        if not rows:
            return
        sql = (
            f"INSERT IGNORE INTO `{config.table_name(shard)}` "
            f"(`phone_number`,`call_serial`) VALUES (%s,%s)"
        )
        cur.executemany(sql, rows)
        inserted += max(cur.rowcount, 0)
        conn.commit()

    with db.connection() as conn:
        with conn.cursor() as cur:
            for phone, serial in iter_rows(local_path):
                # 每 1000 行检查一次即可，避免 150 万次 Event.is_set() 调用
                if (scanned + invalid) % 1000 == 0:
                    _check_shutdown()
                if not _valid_row(phone, serial):
                    invalid += 1
                    if invalid <= 20:
                        logger.warning("[%s] 脏行跳过 phone=%r serial=%r",
                                       local_path.name, phone[:40], serial[:80])
                    continue
                shard = config.shard_of(phone)
                buffers[shard].append((phone, serial))
                scanned += 1
                if len(buffers[shard]) >= config.BATCH_SIZE:
                    flush_shard(conn, cur, shard)
                    if scanned % (config.BATCH_SIZE * 20) == 0:
                        logger.info("[%s] 已处理 %d 行, 入库 %d 行",
                                    local_path.name, scanned, inserted)
            for shard in list(buffers):
                flush_shard(conn, cur, shard)
    logger.info("[%s] 解析完成: 有效 %d 行, 实际入库 %d 行, 脏行跳过 %d 行",
                local_path.name, scanned, inserted, invalid)
    return scanned


def archive_local_file(local_path: Path) -> None:
    config.LOCAL_ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    if not local_path.exists():
        logger.warning("待归档文件已不存在（可能由另一实例处理）: %s", local_path)
        return
    target = config.LOCAL_ARCHIVE_DIR / local_path.name
    shutil.move(str(local_path), str(target))
    logger.info("本地文件归档 -> %s", target)


def cleanup_local_files() -> int:
    """
    清理本地过期文件：archive 的 CSV 与 incoming 的 .part / 残留 CSV 一并处理。

    文件名可反解日期则按日期，否则（如 .part）按 mtime 兜底，
    避免下载中断留下的 50MB 级残留长期占磁盘。墙钟秒数取 config.wall_timestamp()
    （与日期阈值同源于 config.now）。
    """
    cutoff = config.today() - timedelta(days=config.KEEP_LOCAL_FILES_DAYS)
    cutoff_ts = config.wall_timestamp() - config.KEEP_LOCAL_FILES_DAYS * 86400
    removed = 0
    for directory in (config.LOCAL_ARCHIVE_DIR, config.LOCAL_INCOMING_DIR):
        if not directory.exists():
            continue
        for path in directory.glob("*"):
            if not path.is_file() or path.name.startswith("."):
                continue
            file_date = config.call_date_from_name(path.name)
            too_old = ((file_date is not None and file_date < cutoff)
                       or (file_date is None and path.stat().st_mtime < cutoff_ts))
            if too_old:
                path.unlink(missing_ok=True)
                removed += 1
    if removed:
        logger.info("清理本地过期文件 %d 个", removed)
    return removed


def _record_probe_failure(file_name: str, call_date: date, exc: BaseException) -> None:
    """锁外探测的真异常补记 failed + attempts，保住告警出口。

    等待移出临界区后，若认证/断连等真异常只在 CLI 打一条日志就上抛，
    attempts 不累加，/ops/status 的 exhausted / recent_failures 也看不到，
    又退回「多日静默漏导零告警」。故短暂拿锁补一条 running -> failed。
    """
    logger.warning("[%s] 锁外探测异常，记录 failed: %s", file_name, exc)
    with file_lock.import_lock() as acquired:
        if not acquired:
            logger.warning("[%s] 另一进程持有导入锁，跳过失败记录", file_name)
            return
        with db.connection() as conn:
            if db.import_done(conn, file_name):
                return
            if db.mark_start(conn, file_name, call_date):
                db.mark_failed(conn, file_name, f"{type(exc).__name__}: {exc}")


def import_file(call_date: date, poll: bool = True) -> bool:
    """
    导入指定日期的文件。返回 True 表示已入库 / 已由其他实例处理，
    False 表示本次文件尚未就绪（调度下一轮继续）。

    就绪等待在**导入锁外**：wait_for_remote_ready 只做 stat 轮询与稳定判据，
    不持锁、不写 import_log；正常等待 / 优雅停止直接返回 False，日期仍留在
    补导水位；真异常由 _record_probe_failure 补记 failed 后上抛。
    临界区只包「状态 CAS -> 单次下载 -> 解析入库 -> 归档 -> 标记」，不会因
    85 分钟生成窗口长期占锁而让手工补导一直拿到退出码 75。

    历史日期由 wait_for_remote_ready 入口单点判定降为单次立即探测，不受生成窗口限制。
    锁竞争抛 ImportLockContended（让调度层用独立退出码区分）；
    锁内 ImportInterrupted / RemoteFileNotReady 落 not_ready（不累加 attempts）；
    有效行数低于 MIN_IMPORT_ROWS 或下载/解析/入库/归档/连接异常才落 mark_failed。
    """
    file_name = config.remote_file_name(call_date)
    try:
        _ready_name, sig = wait_for_remote_ready(call_date, poll=poll)
    except (RemoteFileNotReady, ImportInterrupted) as exc:
        # 锁外正常等待 / 优雅停止：不写 DB 状态，避免与另一实例的 running 打架；
        # 水位（import_log 中无 done 的日期）下轮仍会覆盖，语义等价于 not_ready。
        logger.info("%s", exc)
        return False
    except Exception as exc:  # noqa: BLE001
        _record_probe_failure(file_name, call_date, exc)
        raise

    with file_lock.import_lock() as acquired:
        if not acquired:
            logger.info("[%s] 另一容器/进程持有导入锁，本次跳过", file_name)
            raise ImportLockContended(file_name)
        with db.connection() as conn:
            if db.import_done(conn, file_name):
                logger.info("[%s] 已完成导入，跳过", file_name)
                return True
            if not db.mark_start(conn, file_name, call_date):
                logger.info("[%s] 已被标记为 done（并发竞态），跳过", file_name)
                return True

        try:
            # 锁内不轮询：用锁外观察到的签名单次下载，签名过期由下载大小校验兜底
            local_path = download_daily_file(call_date, sig=sig)
        except ImportInterrupted as exc:
            # docker stop / 滚动重启是正常运维动作，不是「真失败」：
            # 落 not_ready 留在补导水位、不累加 attempts，下一轮自动重试，
            # 否则连续 5 次重启就会因 attempts 触顶把当天日期挤出水位。
            logger.info("%s", exc)
            with db.connection() as conn:
                db.mark_not_ready(conn, file_name, f"{type(exc).__name__}: {exc}")
            return False
        except RemoteFileNotReady as exc:
            # 待归档签名已过期 / 上游未产出 = 正常等待；不累加 attempts
            logger.info("%s", exc)
            with db.connection() as conn:
                db.mark_not_ready(conn, file_name, f"{type(exc).__name__}: {exc}")
            return False
        except Exception as exc:  # noqa: BLE001
            logger.exception("[%s] 下载阶段异常", file_name)
            with db.connection() as conn:
                db.mark_failed(conn, file_name, f"{type(exc).__name__}: {exc}")
            raise

        try:
            row_count = load_csv_to_mysql(local_path)
            if row_count < config.MIN_IMPORT_ROWS:
                raise ImportDataSuspicious(
                    f"有效行仅 {row_count} 行，低于 MIN_IMPORT_ROWS="
                    f"{config.MIN_IMPORT_ROWS}：疑似占位文件或上游格式漂移，禁止标 done")
            # 先归档再标 done：归档失败会走 mark_failed，下轮重新下载，
            # 不会出现「done 已落库、50MB CSV 却滞留在 incoming」的错配。
            archive_local_file(local_path)
            with db.connection() as conn:
                db.mark_done(conn, file_name, row_count)
            # 半年清理由独立清理线程经 maintenance.maybe_cleanup() 执行，
            # 不挂在导入主链路上。
            return True
        except ImportInterrupted as exc:
            # load_csv_to_mysql 每 1000 行都会 _check_shutdown()；50MB 文件入库
            # 恰是 docker stop 最可能命中的阶段。与下载阶段同口径：落 not_ready、
            # 不累加 attempts，否则连续几次滚动重启就把当天日期挤出补导水位。
            logger.info("[%s] 入库阶段收到终止信号: %s", file_name, exc)
            with db.connection() as conn:
                db.mark_not_ready(conn, file_name, f"{type(exc).__name__}: {exc}")
            return False
        except Exception as exc:  # noqa: BLE001
            logger.exception("[%s] 导入失败", file_name)
            with db.connection() as conn:
                db.mark_failed(conn, file_name, f"{type(exc).__name__}: {exc}")
            raise
