"""导入任务入口：定时任务 / 常驻守护 / 手工清理 / 建表 / 离线自检（唯一任务入口）。

示例（容器部署下均由 run.sh 转调）：
  python -m call_history.cli --check                 # 启动期一致性与依赖自检，不连外部服务
  python -m call_history.cli --init-db                # 只建表
  python -m call_history.cli --once                   # 目标日优先，再按水位补历史缺口
  python -m call_history.cli --once --date 20261229   # 指定日期，强制重试（不受水位判废影响）
  python -m call_history.cli --daemon                 # 常驻：导入主循环 + 独立清理线程
  python -m call_history.cli --cleanup                # 手工强制重跑当日清理

退出码：0 成功；1 文件未就绪；2 配置/参数/依赖错误；3 运行异常；75 导入锁被另一容器持有。
"""
from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
from datetime import date, datetime, timedelta

from . import config, db, deps, maintenance
from .logging_setup import setup_logging
from .sftp_import import (
    ImportInterrupted, ImportLockContended,
    close_session, import_file, request_shutdown, reset_shutdown,
)

logger = logging.getLogger(__name__)

EXIT_NOT_READY = 1
EXIT_CONFIG = 2
EXIT_RUNTIME = 3
EXIT_LOCK_CONTENDED = 75  # EX_TEMPFAIL：让编排层区分「另一容器在跑」与「文件没到」

_stop_event = threading.Event()


def parse_date(text: str) -> date:
    return datetime.strptime(text, "%Y%m%d").date()


def build_targets(limit: int | None = None) -> list[date]:
    """本轮要处理的日期：目标日优先，其次按 pending_dates 的优先级补历史缺口。

    目标日由 config.business_target_date() 统一给出（生成日 + IMPORT_DATE_OFFSET_DAYS）。
    水位来自 import_log 而非进程内存，容器重启 / 编排漏跑都能自动回填缺口；
    pending_dates 已按「从未尝试 > 最久未尝试」排好序，这里不做二次排序，
    否则会把优先级压回纯日期升序、重新引入饥饿。
    not_ready（正常等待上游）不累加 attempts，始终留在水位内。
    """
    target_day = config.business_target_date()
    since = target_day - timedelta(days=config.CATCHUP_DAYS)
    try:
        # 用有序去重而非 set：pending_dates 返回的是优先级顺序，set 会打乱它
        pending = list(dict.fromkeys(db.pending_dates(since, target_day)))
    except Exception as exc:  # noqa: BLE001
        logger.warning("读取补导水位失败，退回默认目标日期: %s", exc)
        return [config.business_target_date()]

    history = [d for d in pending if d < target_day]  # 保留水位的优先级顺序
    targets = ([target_day] if target_day in pending else []) + history
    if not targets:
        # 全部 done 或已判废：给一个无害的兜底目标，import_file 会立即跳过
        targets = [config.business_target_date()]
    cap = limit if limit is not None else config.MAX_TARGETS_PER_ROUND
    return targets[:max(cap, 1)]


def _request_stop(signum, _frame) -> None:
    """SIGTERM/SIGINT：置停止事件 + 唤醒 sftp_import 的可中断等待与清理线程。

    docker stop 会向 PID 1 发 SIGTERM；默认行为直接终止进程，finally 不执行。
    这里转成协作式取消，让 mark_failed / close_session 有机会跑完。
    """
    logger.warning("收到信号 %s，触发优雅停止（等待当前导入收尾）", signum)
    _stop_event.set()
    request_shutdown()


def _idle_wait(seconds: float) -> None:
    _stop_event.wait(max(seconds, 0))


def run_daemon() -> None:
    """常驻主循环：低频守护 + 目标选择；探测节奏唯一由导入链路内层驱动。

    窗口内的高频轮询由 wait_for_remote_ready() 在锁外按 POLL_INTERVAL_SECONDS 完成
    （最多 poll_max_attempts() 次）；本循环只负责每轮重算水位、按
    config.probe_target_now() 单点时段判定挑目标、调用 import_file，以及轮次间
    按 IDLE_POLL_INTERVAL_SECONDS 低频等待。两层不再各维护一套 15s/300s 计时器：
    历史缺口天然按低频轮次节流，窗口后仍以低频单次探测覆盖上游延迟产出。
    """
    logger.info("daemon 启动，时区=%s，补导水位=%d 天，目标日偏移=%d，生成窗口 %s~%s，"
                "窗口内间隔=%ds（由导入链路内层驱动），守护间隔=%ds",
                config.APP_TIMEZONE, config.CATCHUP_DAYS, config.IMPORT_DATE_OFFSET_DAYS,
                config.WINDOW_START, config.WINDOW_END, config.POLL_INTERVAL_SECONDS,
                config.IDLE_POLL_INTERVAL_SECONDS)

    # 清理与导入解耦：导入可能在窗口内阻塞轮询 85 分钟，清理不能跟着停摆。
    # 「每日一次」仍由 ops_log CAS 保证，线程只负责低频唤醒与失败自愈重试。
    cleanup_thread = threading.Thread(
        target=maintenance.run_cleanup_loop,
        args=(_stop_event,),
        name="call_history-cleanup",
        daemon=True,
    )
    cleanup_thread.start()
    try:
        while not _stop_event.is_set():
            target_day = config.business_target_date()
            targets = build_targets()
            # 时段判定唯一来源 config.probe_target_now()：窗口起点前把目标日从
            # 本轮目标中剔除，只按水位补历史缺口；连历史缺口都没有就低频等待。
            # 窗口已过仍保留目标日，由 wait_for_remote_ready 降级为单次立即探测。
            if not config.probe_target_now(target_day):
                targets = [d for d in targets if d != target_day]
            if not targets:
                _idle_wait(config.IDLE_POLL_INTERVAL_SECONDS)
                continue

            for target in targets:
                if _stop_event.is_set():
                    break
                try:
                    # 是否允许窗口轮询由 wait_for_remote_ready -> config.is_poll_target 单点判定
                    import_file(target, poll=True)
                except ImportLockContended:
                    # 补导容器正在跑：低频等待，不把锁竞争当作失败累加
                    break
                except ImportInterrupted:
                    raise
                except Exception as exc:  # noqa: BLE001
                    logger.exception("导入 %s 出错: %s", config.remote_file_name(target), exc)

            if _stop_event.is_set():
                break
            _idle_wait(config.IDLE_POLL_INTERVAL_SECONDS)
    finally:
        cleanup_thread.join(timeout=5)
    logger.info("daemon 已优雅退出")


def dispatch(args: argparse.Namespace) -> None:
    if args.check:
        for line in config.validate():
            print(line)
        print("配置自检通过")
        return

    if args.init_db:
        db.init_schema()
        print("数据库初始化完成")
        return

    if args.cleanup:
        result = maintenance.maybe_cleanup(force=True)
        print(result.get("skipped") or maintenance.describe())
        return

    if args.daemon:
        run_daemon()
        return

    # --once：未指定 --date 时从 import_log 重算水位，目标日优先、再顺带补回漏导文件
    # --no-poll 用于一次性单次探测，只处理一个目标，不做历史补导。
    targets = ([args.date] if args.date
               else build_targets(limit=1 if args.no_poll else None))
    logger.info("本次目标 %d 个: %s", len(targets),
                ", ".join(str(t) for t in targets))
    failed: list[date] = []
    for i, target in enumerate(targets, 1):
        if _stop_event.is_set():
            break
        logger.info("[%d/%d] 目标日期=%s", i, len(targets), target)
        try:
            # 单点判定：wait_for_remote_ready 内部按 config.is_poll_target 决定是否窗口轮询
            ok = import_file(target, poll=not args.no_poll)
        except ImportLockContended:
            logger.warning("导入锁被另一容器持有；以退出码 %d 结束供编排层识别",
                           EXIT_LOCK_CONTENDED)
            sys.exit(EXIT_LOCK_CONTENDED)
        if not ok:
            failed.append(target)
    if failed:
        logger.error("本次未就绪日期: %s；退出码 %d 供调度系统感知；下轮调度会继续重试",
                     ", ".join(str(t) for t in failed), EXIT_NOT_READY)
        sys.exit(EXIT_NOT_READY)


def main() -> None:
    setup_logging()
    parser = argparse.ArgumentParser(description="call_history 导入任务")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--once", action="store_true",
                       help="单次导入（目标日优先，再补 CATCHUP_DAYS 内缺口）")
    group.add_argument("--daemon", action="store_true",
                       help="常驻轮询进程，导入主循环 + 独立每日清理线程")
    group.add_argument("--cleanup", action="store_true",
                       help="手工强制重跑当日清理（与清理线程共用抢占槽，不会重复扫描）")
    group.add_argument("--init-db", action="store_true", help="初始化分表（唯一建表入口）")
    group.add_argument("--check", action="store_true",
                       help="启动期配置与依赖一致性自检，不连 MySQL / SFTP")
    parser.add_argument("--date", type=parse_date, default=None,
                        help="目标文件日期 YYYYMMDD；指定时忽略水位与判废，强制重试")
    parser.add_argument("--no-poll", action="store_true", help="只探测一次远端，不等待")
    args = parser.parse_args()

    # 避免组合出被静默忽略的参数
    if args.date and not args.once:
        parser.error("--date 只能与 --once 组合")
    if args.no_poll and not args.once:
        parser.error("--no-poll 只能与 --once 组合")

    try:
        # CLI 走全量校验（含运行时必需项 + 导入窗口/水位约束）
        config.validate()
        # 镜像与挂卷代码独立构建，启动期比对依赖版本，确保运行环境匹配
        dep_lines = deps.verify()
        logger.info("依赖契约校验通过: %s", ", ".join(dep_lines))
    except (config.ConfigurationError, deps.DependencyError) as exc:
        print(f"配置/依赖错误: {exc}", file=sys.stderr)
        sys.exit(EXIT_CONFIG)

    _stop_event.clear()
    reset_shutdown()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _request_stop)
        except (ValueError, OSError):
            logger.debug("信号 %s 无法注册处理器，已跳过", sig)

    try:
        dispatch(args)
    except ImportInterrupted as exc:
        logger.info("已优雅中止: %s", exc)
    except config.ConfigurationError as exc:
        print(f"配置错误: {exc}", file=sys.stderr)
        sys.exit(EXIT_CONFIG)
    except Exception as exc:  # noqa: BLE001
        logger.exception("运行失败")
        print(f"运行失败: {exc}", file=sys.stderr)
        sys.exit(EXIT_RUNTIME)
    finally:
        # 常驻容器复用的 SSH/SFTP 长连接在进程退出时显式释放
        close_session()


if __name__ == "__main__":
    main()
