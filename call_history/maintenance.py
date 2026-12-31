"""
清理闭环唯一入口：过期数据、本地残留、僵死 running、运维状态记录。

设计要点：
  · 独立清理线程由 cli.run_daemon() 拉起，调用 run_cleanup_loop()；清理与导入
    主循环互不阻塞（导入长轮询期间清理仍按低频自愈重试）；
  · --cleanup 只作为手工强制入口，与清理线程共用同一抢占槽，不会重复扫描；
  · 每次结果（耗时、删除行数、错误、已清理水位）写入 ops_log，经 /ops/status 可观测；
    僵死 running 复位不挂在清理槽位上，每低频轮次独立执行并单独写回计数；
  · 水位未推进时 purge_expired 跳过 100 张表的空扫描；水位推进时它还是
    范围 DELETE 的下界（8 位日期前缀，只扫新增过期区间）；import_log 清理两种情形都执行。
"""
from __future__ import annotations

import logging
import time
from typing import Any

from . import config, db, sftp_import

logger = logging.getLogger(__name__)


def maybe_cleanup(force: bool = False) -> dict[str, Any]:
    """尝试执行一次当日清理；返回结构化结果（不抛给调用主循环）。

    force=False：仅当日尚未成功清理、且没有另一进程在跑时才执行；
    force=True ：手工强制重跑当天（仍尊重 running 保护，且忽略水位跳过）。
    抢占失败返回 {"skipped": 原因}，不视为错误。
    """
    call_date = config.today()
    if not db.claim_cleanup_slot(call_date, force=force):
        return {"skipped": "今日已清理或另一进程正在清理", "date": call_date.isoformat()}

    started = time.monotonic()  # 纯耗时计时，不参与任何业务日期判断
    try:
        skip_cutoff = None if force else db.last_cleanup_cutoff()
        deleted, cutoff = db.purge_expired(skip_cutoff=skip_cutoff)
        removed = sftp_import.cleanup_local_files()
        seconds = int(time.monotonic() - started)
        db.record_cleanup_result(call_date, deleted=deleted, removed=removed,
                                 seconds=seconds, error=None, cutoff=cutoff)
        result = {
            "date": call_date.isoformat(), "cutoff": cutoff.isoformat(),
            "deleted": deleted, "removed_local_files": removed,
            "seconds": seconds,
        }
        logger.info("每日清理完成: %s", result)
        return result
    except Exception as exc:  # noqa: BLE001
        seconds = int(time.monotonic() - started)
        message = f"{type(exc).__name__}: {exc}"
        db.record_cleanup_result(call_date, deleted=0, removed=0,
                                 seconds=seconds, error=message)
        logger.exception("每日清理失败（已记入 ops_log）")
        raise


def run_cleanup_loop(stop_event, interval: float | None = None,
                     max_rounds: int | None = None) -> None:
    """清理线程主体：每轮尝试一次当日清理，异常只告警，绝不打断导入主循环。

    「每日一次」由 ops_log 的 CAS 保证，本循环只负责低频唤醒；stop_event.wait()
    可中断，SIGTERM 后无需等满一个低频间隔。max_rounds 仅供离线测试收敛。
    僵死 running 复位不挂在「当日清理抢到槽」上：每低频轮次独立执行，节奏与
    STALE_RUNNING_SECONDS 匹配，且复位失败不影响清理闭环本身。
    """
    seconds = config.IDLE_POLL_INTERVAL_SECONDS if interval is None else interval
    rounds = 0
    while not stop_event.is_set():
        try:
            stale = db.reset_stale_running()
            # 复位结果单独写 ops_log：与「当日清理是否抢到槽」解耦，
            # /ops/status 的 reset_stale 反映最近一轮清理线程的实际动作。
            db.record_stale_reset(stale)
            if stale:
                logger.info("清理线程复位僵死 running 记录 %d 条", stale)
        except Exception as exc:  # noqa: BLE001
            logger.warning("僵死复位失败（不影响清理闭环）: %s", exc)
        try:
            result = maybe_cleanup()
            if "skipped" not in result:
                logger.info("每日清理已执行: %s", result)
        except Exception as exc:  # noqa: BLE001
            logger.warning("每日清理失败（已记入 ops_log，下轮按状态重试）: %s", exc)
        rounds += 1
        if max_rounds is not None and rounds >= max_rounds:
            return
        stop_event.wait(max(seconds, 0))


def describe() -> str:
    """供 --cleanup 打印的一行结果摘要。"""
    status = db.cleanup_status()
    if status.get("state") in ("never", "running", "error"):
        return (f"清理状态={status['state']}，最近日期={status.get('last_cleanup_date')}，"
                f"耗时={status.get('seconds')}s，错误={status.get('error')}")
    return (f"清理完成: 日期={status.get('last_cleanup_date')}, "
            f"水位={status.get('last_cleanup_cutoff')}, "
            f"删除记录={status.get('deleted')}, 删除本地文件={status.get('removed_local_files')}, "
            f"复位僵死={status.get('reset_stale')}, 耗时={status.get('seconds')}s")
