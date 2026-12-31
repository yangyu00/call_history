"""CLI 层：补导水位、daemon 低频等待、清理线程、参数组合、启动校验、优雅停止、退出码。"""
from __future__ import annotations

import sys
from datetime import date, datetime, timedelta

import pytest

from call_history import cli, config, db, deps, maintenance, sftp_import
from tests.fakes import RecConn

FROZEN = datetime(2026, 12, 30, 9, 0, 0, tzinfo=config.APP_TZ)


@pytest.fixture(autouse=True)
def _stub_cleanup_thread(monkeypatch):
    """桩掉清理线程主体，离线用例不连 DB、join 不空等。"""
    monkeypatch.setattr(maintenance, "run_cleanup_loop", lambda stop: None)


# ------------------------------------------------------------------ 补导水位
def test_exhausted_history_gap_never_blocks_today(monkeypatch):
    today = config.today()
    gap = today - timedelta(days=2)
    monkeypatch.setattr(
        db, "pending_dates",
        lambda since, until: [d for d in
                              (since + timedelta(days=i) for i in range(8))
                              if d <= until],
    )
    targets = cli.build_targets()
    assert targets[0] == today
    assert gap in targets[1:]


def test_build_targets_puts_today_first(monkeypatch):
    """目标日永远第一；历史部分保留 pending_dates 的优先级顺序，不做二次排序。"""
    today = config.today()
    history = [today - timedelta(days=d) for d in (3, 2, 1)]
    priority_order = list(reversed(history))
    monkeypatch.setattr(db, "pending_dates", lambda s, u: priority_order + [today])
    got = cli.build_targets()
    assert got[0] == today
    assert got[1:] == priority_order


def test_build_targets_falls_back_when_log_unreadable(monkeypatch):
    def boom(*a, **kw):
        raise RuntimeError("no table")
    monkeypatch.setattr(db, "pending_dates", boom)
    assert cli.build_targets() == [config.business_target_date()]


def test_offset_targets_follow_business_date(monkeypatch):
    monkeypatch.setattr(config, "now", lambda: FROZEN)
    monkeypatch.setattr(config, "IMPORT_DATE_OFFSET_DAYS", -1)
    monkeypatch.setattr(db, "pending_dates",
                        lambda since, until: [until - timedelta(days=1), until])
    assert cli.build_targets() == [date(2026, 12, 29), date(2026, 12, 28)]


# ------------------------------------------------------------------ daemon
def test_daemon_recomputes_waterline_each_round(monkeypatch):
    class StopLoop(Exception):
        pass

    hist = date(2026, 12, 29)
    calls = []
    monkeypatch.setattr(cli, "build_targets", lambda: [hist])
    monkeypatch.setattr(cli, "import_file",
                        lambda d, poll: calls.append((d, poll)) or True)
    monkeypatch.setattr(cli, "_idle_wait",
                        lambda s: (_ for _ in ()).throw(StopLoop()))
    cli._stop_event.clear()
    with pytest.raises(StopLoop):
        cli.run_daemon()
    # CLI 只传 poll 意图，是否窗口轮询由 download_daily_file 单点判定
    assert calls == [(hist, True)]
    cli._stop_event.clear()


def test_daemon_starts_independent_cleanup_thread(monkeypatch):
    """清理与导入解耦：daemon 必须拉起独立线程并共享停止事件。"""
    seen = []
    monkeypatch.setattr(maintenance, "run_cleanup_loop", lambda stop: seen.append(stop))
    monkeypatch.setattr(cli, "build_targets", lambda: [config.business_target_date()])
    monkeypatch.setattr(cli, "import_file", lambda d, poll: True)
    monkeypatch.setattr(cli, "_idle_wait", lambda s: cli._stop_event.set())
    cli._stop_event.clear()
    cli.run_daemon()
    assert len(seen) == 1 and seen[0] is cli._stop_event
    cli._stop_event.clear()


def test_daemon_probes_target_after_window(monkeypatch):
    """窗口结束后仍以低频调用 import_file，覆盖上游延迟产出（漏导自愈）。"""
    frozen = datetime(2026, 12, 31, 10, 30, 0, tzinfo=config.APP_TZ)
    monkeypatch.setattr(config, "now", lambda: frozen)
    monkeypatch.setattr(config, "today", lambda: frozen.date())
    calls = []
    monkeypatch.setattr(cli, "build_targets", lambda: [frozen.date()])
    monkeypatch.setattr(cli, "import_file",
                        lambda d, poll: calls.append((d, poll)) or True)
    monkeypatch.setattr(cli, "_idle_wait", lambda s: cli._stop_event.set())
    cli._stop_event.clear()
    cli.run_daemon()
    assert calls == [(frozen.date(), True)]
    cli._stop_event.clear()


def test_daemon_waits_before_window_without_probing(monkeypatch):
    """尚未到窗口起点：纯低频等待，不建 SFTP 连接、不持有导入锁。"""
    frozen = datetime(2026, 12, 31, 2, 0, 0, tzinfo=config.APP_TZ)
    monkeypatch.setattr(config, "now", lambda: frozen)
    monkeypatch.setattr(config, "today", lambda: frozen.date())
    waits = []
    monkeypatch.setattr(cli, "build_targets", lambda: [frozen.date()])
    monkeypatch.setattr(cli, "import_file",
                        lambda d, poll: pytest.fail("窗口前不应探测"))
    monkeypatch.setattr(cli, "_idle_wait",
                        lambda s: waits.append(s) or cli._stop_event.set())
    cli._stop_event.clear()
    cli.run_daemon()
    assert waits == [config.IDLE_POLL_INTERVAL_SECONDS]
    cli._stop_event.clear()


def test_daemon_before_window_with_history_gap_never_touches_target(monkeypatch):
    """组合场景：窗口起点前 + 水位有历史缺口，只补历史，不把目标日交给 import_file。

    覆盖的边界是：水位非空时也不能在窗口起点前对目标日做无谓探测，
    就绪等待虽在导入锁外，凌晨空等窗口同样纯属浪费 SFTP/DB。
    """
    frozen = datetime(2026, 12, 31, 2, 0, 0, tzinfo=config.APP_TZ)
    monkeypatch.setattr(config, "now", lambda: frozen)
    monkeypatch.setattr(config, "today", lambda: frozen.date())
    gaps = [frozen.date() - timedelta(days=d) for d in (3, 2, 1)]
    calls, waits = [], []
    monkeypatch.setattr(cli, "build_targets", lambda: [frozen.date()] + gaps)
    monkeypatch.setattr(cli, "import_file",
                        lambda d, poll: calls.append((d, poll)) or False)
    monkeypatch.setattr(cli, "_idle_wait",
                        lambda s: waits.append(s) or cli._stop_event.set())
    cli._stop_event.clear()
    cli.run_daemon()
    assert [d for d, _ in calls] == gaps
    assert frozen.date() not in [d for d, _ in calls]
    assert waits == [config.IDLE_POLL_INTERVAL_SECONDS]
    cli._stop_event.clear()


def test_daemon_stops_on_stop_event(monkeypatch):
    cli._stop_event.set()
    monkeypatch.setattr(cli, "build_targets",
                        lambda: pytest.fail("停止事件已置位，不应再计算水位"))
    cli.run_daemon()
    cli._stop_event.clear()


def test_daemon_is_low_frequency_guard_not_second_poll_loop(monkeypatch):
    """节奏收敛：窗口内高频轮询归导入链路内层，daemon 外层只做低频守护。

    外层不再维护 15s/300s 双计时器，每轮把目标日与历史缺口各交给 import_file
    一次（历史日期由内层降为单次探测），然后统一低频等待；历史缺口因此天然
    按 IDLE_POLL_INTERVAL_SECONDS 节流，不会被 15s 轮次重复探测数百次。
    """
    frozen = datetime(2026, 12, 31, 9, 0, 0, tzinfo=config.APP_TZ)
    monkeypatch.setattr(config, "now", lambda: frozen)
    monkeypatch.setattr(config, "today", lambda: frozen.date())
    gaps = [frozen.date() - timedelta(days=d) for d in (2, 1)]
    monkeypatch.setattr(cli, "build_targets", lambda: [frozen.date()] + gaps)
    calls, waits = [], []
    monkeypatch.setattr(cli, "import_file", lambda d, poll: calls.append((d, poll)) or True)

    def idle(seconds):
        waits.append(seconds)
        if len(waits) >= 3:
            cli._stop_event.set()
    monkeypatch.setattr(cli, "_idle_wait", idle)
    cli._stop_event.clear()
    cli.run_daemon()
    assert waits == [config.IDLE_POLL_INTERVAL_SECONDS] * 3
    assert calls == [(frozen.date(), True), (gaps[0], True), (gaps[1], True)] * 3
    assert all(poll is True for _, poll in calls)
    cli._stop_event.clear()


def test_daemon_waits_on_lock_contention(monkeypatch):
    waits: list[int] = []
    cli._stop_event.clear()
    monkeypatch.setattr(cli, "build_targets", lambda: [config.business_target_date()])
    monkeypatch.setattr(cli, "import_file",
                        lambda d, poll: (_ for _ in ()).throw(
                            sftp_import.ImportLockContended("x.csv")))
    monkeypatch.setattr(cli, "_idle_wait", lambda s: waits.append(s) or cli._stop_event.set())
    cli.run_daemon()
    assert waits == [config.IDLE_POLL_INTERVAL_SECONDS]
    cli._stop_event.clear()


# ------------------------------------------------------------------ 参数 / 启动
def test_cli_rejects_silent_combinations(monkeypatch):
    for argv in (["call_history.cli", "--cleanup", "--date", "20261229"],
                 ["call_history.cli", "--init-db", "--no-poll"]):
        monkeypatch.setattr(sys, "argv", argv)
        with pytest.raises(SystemExit) as exc:
            cli.main()
        assert exc.value.code == 2


def test_main_validates_config_before_dispatch(monkeypatch):
    def boom():
        raise config.ConfigurationError("校验故意失败")
    monkeypatch.setattr(config, "validate", boom)
    monkeypatch.setattr(cli, "dispatch", lambda args: pytest.fail("不应进入 dispatch"))
    monkeypatch.setattr(sys, "argv", ["call_history.cli", "--cleanup"])
    with pytest.raises(SystemExit) as exc:
        cli.main()
    assert exc.value.code == cli.EXIT_CONFIG


def test_main_rejects_dependency_mismatch(monkeypatch):
    """镜像依赖与挂卷 requirements.txt 不一致时 fail fast，不进 dispatch。"""
    def boom():
        raise deps.DependencyError("uvicorn 版本不符")
    monkeypatch.setattr(deps, "verify", boom)
    monkeypatch.setattr(cli, "dispatch", lambda args: pytest.fail("不应进入 dispatch"))
    monkeypatch.setattr(sys, "argv", ["call_history.cli", "--check"])
    with pytest.raises(SystemExit) as exc:
        cli.main()
    assert exc.value.code == cli.EXIT_CONFIG


def test_check_prints_summary(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["call_history.cli", "--check"])
    cli.main()
    out = capsys.readouterr().out
    assert "配置自检通过" in out
    assert "时区=" in out and "BASE_DIR=" in out


def test_main_releases_sftp_session(monkeypatch):
    called: list[int] = []
    monkeypatch.setattr(cli, "close_session", lambda: called.append(1))
    monkeypatch.setattr(db, "init_schema", lambda: None)
    monkeypatch.setattr(sys, "argv", ["call_history.cli", "--init-db"])
    cli.main()
    assert called == [1]


def test_cli_exit_codes_are_distinct():
    assert cli.EXIT_NOT_READY == 1
    assert cli.EXIT_CONFIG == 2
    assert cli.EXIT_RUNTIME == 3
    assert cli.EXIT_LOCK_CONTENDED == 75


def test_once_lock_contended_uses_dedicated_exit_code(monkeypatch):
    monkeypatch.setattr(cli, "build_targets", lambda limit=None: [config.business_target_date()])
    monkeypatch.setattr(cli, "import_file",
                        lambda t, poll: (_ for _ in ()).throw(
                            sftp_import.ImportLockContended("x.csv")))
    args = type("Args", (), {
        "check": False, "init_db": False, "cleanup": False, "daemon": False,
        "date": None, "no_poll": False,
    })()
    with pytest.raises(SystemExit) as exc:
        cli.dispatch(args)
    assert exc.value.code == cli.EXIT_LOCK_CONTENDED


# ------------------------------------------------------------------ 优雅停止
def test_request_stop_sets_events(monkeypatch):
    cli._stop_event.clear()
    sftp_import.reset_shutdown()
    cli._request_stop(15, None)
    assert cli._stop_event.is_set()
    assert sftp_import._shutdown.is_set()
    cli._stop_event.clear()
    sftp_import.reset_shutdown()
