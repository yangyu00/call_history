"""导入链路：解析/批量、SFTP 探测与下载、会话、跨容器锁、中断收尾、本地残留清理。"""
from __future__ import annotations

import errno
import os
import time
from contextlib import contextmanager
from datetime import date, datetime as real_datetime, timedelta

import pytest

from call_history import config, db, file_lock, sftp_import
from tests.fakes import RecConn

FROZEN = real_datetime(2026, 12, 30, 9, 0, 0, tzinfo=config.APP_TZ)


def _grant_lock(monkeypatch, acquired=True):
    @contextmanager
    def _lock():
        yield acquired
    monkeypatch.setattr(sftp_import.file_lock, "import_lock", _lock)


# ------------------------------------------------------------------ 解析与批量
def test_iter_rows(tmp_path):
    f = tmp_path / "F0929720261229000000.csv"
    f.write_text(
        "1370646101\t20261228084183632081783\n"
        "13563644608\t2026122818292303002289164\n"
        "\n"
        "bad_line\n"
        "13969995769\t2026122813522041120871905\n",
        encoding="utf-8",
    )
    assert list(sftp_import.iter_rows(f)) == [
        ("1370646101", "20261228084183632081783"),
        ("13563644608", "2026122818292303002289164"),
        ("13969995769", "2026122813522041120871905"),
    ]


def test_load_csv_to_mysql(tmp_path, monkeypatch):
    sink = []
    monkeypatch.setattr(sftp_import.db, "connection", lambda: RecConn(sink))
    f = tmp_path / "F0929720261229000000.csv"
    f.write_text(
        "1370646101\t20261228084183632081783\n"
        "1370646101\t20261228084183632081784\n"
        "13563644608\t2026122818292303002289164\n"
        "13969995769\t2026122813522041120871905\n",
        encoding="utf-8",
    )
    assert sftp_import.load_csv_to_mysql(f) == 4
    rows = [r for _, batch in sink for r in batch]
    assert len(rows) == 4
    assert all(len(r) == 2 and isinstance(r[0], str) and isinstance(r[1], str)
               for r in rows)
    assert all("INSERT IGNORE" in sql and "ON DUPLICATE" not in sql
               for sql, _ in sink)
    for sql, batch in sink:
        shard_tables = {config.table_of(r[0]) for r in batch}
        assert len(shard_tables) == 1
        assert f"`{shard_tables.pop()}`" in sql
    assert sink and all(isinstance(args, list) for _, args in sink)


def test_duplicate_rows_never_trigger_update(tmp_path, monkeypatch):
    sink = []
    monkeypatch.setattr(sftp_import.db, "connection", lambda: RecConn(sink))
    f = tmp_path / "F0929720261229000000.csv"
    serial = "20261228084183632081783"
    f.write_text(f"1370646101\t{serial}\n" * 3, encoding="utf-8")
    assert sftp_import.load_csv_to_mysql(f) == 3
    sqls = [sql for sql, _ in sink]
    assert sqls and all("INSERT IGNORE" in s for s in sqls)
    assert not any("UPDATE" in s.upper() or "ON DUPLICATE" in s.upper() for s in sqls)
    assert len([r for _, batch in sink for r in batch]) == 3


def test_batch_is_per_shard_not_global(tmp_path, monkeypatch):
    sink = []
    monkeypatch.setattr(sftp_import.db, "connection", lambda: RecConn(sink))
    n = config.BATCH_SIZE * 2 + 3
    f = tmp_path / "F0929720261229000000.csv"
    f.write_text("".join(f"1370646101\t20261228{i:016d}\n" for i in range(n)),
                 encoding="utf-8")
    assert sftp_import.load_csv_to_mysql(f) == n
    batches = [rows for sql, rows in sink if isinstance(rows, list)]
    assert [len(b) for b in batches] == [config.BATCH_SIZE, config.BATCH_SIZE, 3]
    assert all("INSERT IGNORE" in sql for sql, _ in sink)


def test_invalid_rows_skipped_explicitly(tmp_path, monkeypatch):
    sink = []
    monkeypatch.setattr(sftp_import.db, "connection", lambda: RecConn(sink))
    f = tmp_path / "F0929720261229000000.csv"
    f.write_text(
        "1370646101\t20261228084183632081783\n"
        "1370646101\tabcdefgh123456\n"
        + ("1" * 21) + "\t20261228084183632081783\n"
        + "1370646101\t" + ("2" * 65) + "\n",
        encoding="utf-8",
    )
    assert sftp_import.load_csv_to_mysql(f) == 1
    assert [r for _, batch in sink for r in batch] == [
        ("1370646101", "20261228084183632081783")]


def test_replacement_char_is_rejected():
    assert not sftp_import._valid_row("1370646101", "20261228\ufffd123")
    assert not sftp_import._valid_row("137\ufffd", "20261228084183632081783")
    assert sftp_import._valid_row("1370646101", "20261228084183632081783")


# ------------------------------------------------------------------ 就绪判据 / 探测
def test_assess_remote_rejects_placeholder_file():
    ready, reason = sftp_import.assess_remote(None)
    assert not ready and "尚未出现" in reason
    ready, reason = sftp_import.assess_remote((0, 1767136800))
    assert not ready and "0B" in reason
    assert sftp_import.assess_remote((57_220_479, 1767136800))[0]
    assert sftp_import.assess_remote((69_026_926, 1767223260))[0]


def test_no_poll_downloads_in_single_probe(monkeypatch):
    sig = (57_220_479, 1767136800)
    monkeypatch.setattr(sftp_import, "remote_stat", lambda name: sig)
    calls = []
    monkeypatch.setattr(sftp_import, "_download",
                        lambda name, size, path: calls.append((name, size, path)))
    path = sftp_import.download_daily_file(date(2026, 12, 29), poll=False)
    assert calls == [(config.remote_file_name(date(2026, 12, 29)), sig[0], path)]


def test_poll_skips_placeholder_then_waits_for_stable(monkeypatch):
    """目标日窗口内：占位文件不触发下载，签名连续稳定后才拉。"""
    seq = iter([(0, 1), (57_220_479, 2), (57_220_479, 2), (57_220_479, 2)])
    monkeypatch.setattr(sftp_import, "remote_stat", lambda name: next(seq))
    now_dt = config.now()
    monkeypatch.setattr(config, "window_bounds",
                        lambda d: (now_dt - timedelta(hours=1), now_dt + timedelta(hours=1)))
    monkeypatch.setattr(config, "POLL_INTERVAL_SECONDS", 0)
    calls = []
    monkeypatch.setattr(sftp_import, "_download",
                        lambda name, size, path: calls.append(size))
    sftp_import.reset_shutdown()
    sftp_import.download_daily_file(config.today(), poll=True)
    assert calls == [57_220_479]


def test_infra_error_is_not_swallowed_as_not_ready(monkeypatch):
    """断连/认证失败等真异常必须上抛，不能吞成「文件还没到」静默漏导。"""
    probes = []

    def boom(name):
        probes.append(name)
        raise OSError(errno.ECONNRESET, "Socket is closed")

    monkeypatch.setattr(sftp_import, "remote_stat", boom)
    monkeypatch.setattr(sftp_import, "_interruptible_sleep", lambda s: None)
    sftp_import.reset_shutdown()
    with pytest.raises(OSError):
        sftp_import.download_daily_file(config.today(), poll=True)
    assert len(probes) == 1, "真异常应立即上抛，不得继续轮询到次数耗尽"


def test_lock_external_probe_failure_lands_in_mark_failed(monkeypatch):
    """就绪等待移出锁后，真异常仍要补记 failed + attempts，保住告警出口。"""
    _grant_lock(monkeypatch)
    monkeypatch.setattr(db, "connection", lambda: RecConn([]))
    monkeypatch.setattr(db, "import_done", lambda conn, name: False)
    monkeypatch.setattr(db, "mark_start", lambda conn, name, d: True)
    failed, not_ready = [], []
    monkeypatch.setattr(db, "mark_failed",
                        lambda conn, name, err: failed.append(err))
    monkeypatch.setattr(db, "mark_not_ready",
                        lambda conn, name, err: not_ready.append(err))
    monkeypatch.setattr(sftp_import, "wait_for_remote_ready",
                        lambda d, poll=True: (_ for _ in ()).throw(
                            OSError("sftp auth failed")))
    with pytest.raises(OSError):
        sftp_import.import_file(date(2026, 12, 29))
    assert failed and "sftp auth failed" in failed[0]
    assert not_ready == []


def test_poll_true_on_history_date_probes_once(monkeypatch):
    """入口单点判定：调用方误传 poll=True 时，历史日期也只探测一次。"""
    hist = config.today() - timedelta(days=3)
    assert config.is_poll_target(hist) is False
    probes = []

    def fake_stat(name):
        probes.append(name)
        return None

    monkeypatch.setattr(sftp_import, "remote_stat", fake_stat)
    monkeypatch.setattr(sftp_import, "_interruptible_sleep", lambda s: None)
    sftp_import.reset_shutdown()
    with pytest.raises(sftp_import.RemoteFileNotReady):
        sftp_import.download_daily_file(hist, poll=True)
    assert len(probes) == 1
    assert probes[0] == config.remote_file_name(hist)


def test_window_expired_falls_back_to_single_probe(monkeypatch):
    frozen = real_datetime(2099, 1, 1, 14, 0, 0, tzinfo=config.APP_TZ)
    monkeypatch.setattr(config, "now", lambda: frozen)
    monkeypatch.setattr(config, "today", lambda: frozen.date())
    sig = (69_026_926, 1767223260)
    monkeypatch.setattr(sftp_import, "remote_stat", lambda name: sig)
    calls = []
    monkeypatch.setattr(sftp_import, "_download",
                        lambda name, size, path: calls.append(size))
    sftp_import.reset_shutdown()
    sftp_import.download_daily_file(config.today(), poll=True)
    assert calls == [sig[0]]


def test_download_retry_refreshes_remote_signature(monkeypatch):
    """上游在失败期间重传/替换文件：重试必须重新观察远端签名。"""
    old_sig, new_sig = (57_220_479, 1), (69_026_926, 2)
    monkeypatch.setattr(sftp_import, "remote_stat", lambda name: new_sig)
    monkeypatch.setattr(sftp_import, "_interruptible_sleep", lambda s: None)
    sizes = []

    def fake_download(name, size, path):
        sizes.append(size)
        if len(sizes) == 1:
            raise IOError("connection reset")

    monkeypatch.setattr(sftp_import, "_download", fake_download)
    path = sftp_import.download_daily_file(date(2026, 12, 29), poll=False, sig=old_sig)
    assert sizes == [old_sig[0], new_sig[0]]
    assert path == config.LOCAL_INCOMING_DIR / config.remote_file_name(date(2026, 12, 29))


def test_download_retry_treats_stale_signature_as_not_ready(monkeypatch):
    """重试前签名失效属正常等待：抛 RemoteFileNotReady，由状态机落 not_ready。"""
    monkeypatch.setattr(sftp_import, "remote_stat", lambda name: None)
    monkeypatch.setattr(sftp_import, "_interruptible_sleep", lambda s: None)
    calls = []

    def fake_download(name, size, path):
        calls.append(size)
        raise IOError("connection reset")

    monkeypatch.setattr(sftp_import, "_download", fake_download)
    sftp_import.reset_shutdown()
    with pytest.raises(sftp_import.RemoteFileNotReady, match="重试前远端签名失效"):
        sftp_import.download_daily_file(date(2026, 12, 29), poll=False,
                                        sig=(57_220_479, 1))
    assert len(calls) == 1


def _stat_with(exc, monkeypatch):
    broken: list[int] = []
    monkeypatch.setattr(sftp_import, "_break_session", lambda: broken.append(1))
    monkeypatch.setattr(sftp_import, "_close_if_owned", lambda session, owned: None)

    class SFTP:
        def stat(self, path):
            raise exc

    monkeypatch.setattr(sftp_import, "_get_session",
                        lambda: ((object(), SFTP()), False))
    return broken


def test_remote_stat_enoent_is_missing_without_rebuild(monkeypatch):
    broken = _stat_with(IOError(errno.ENOENT, "No such file"), monkeypatch)
    assert sftp_import.remote_stat("F0929720261230000000.csv") is None
    assert broken == []


def test_remote_stat_connection_error_rebuilds_and_reraises(monkeypatch):
    broken = _stat_with(OSError(errno.ECONNRESET, "Socket is closed"), monkeypatch)
    with pytest.raises(OSError):
        sftp_import.remote_stat("F0929720261230000000.csv")
    assert len(broken) == 2


def test_session_alive_rejects_dead_transport():
    class Transport:
        def __init__(self, active): self._active = active
        def is_active(self): return self._active

    class Client:
        def __init__(self, active): self._t = Transport(active)
        def get_transport(self): return self._t

    class Sock:
        closed = False

    class SFTP:
        sock = Sock()

    assert not sftp_import._session_alive((Client(False), SFTP()))
    assert sftp_import._session_alive((Client(True), SFTP()))


# ------------------------------------------------------------------ import_file 状态机
_SIG = (57_220_479, 1767136800)


def _stub_import_state(monkeypatch):
    """状态机公共桩：记录 done / failed / not_ready / archive，避免逐用例复制。"""
    calls: dict[str, list] = {"done": [], "failed": [], "not_ready": [], "archive": []}
    monkeypatch.setattr(db, "connection", lambda: RecConn([]))
    monkeypatch.setattr(db, "import_done", lambda conn, name: False)
    monkeypatch.setattr(db, "mark_start", lambda conn, name, d: True)
    monkeypatch.setattr(db, "mark_done",
                        lambda conn, name, n: calls["done"].append(n))
    monkeypatch.setattr(db, "mark_failed",
                        lambda conn, name, err: calls["failed"].append(err))
    monkeypatch.setattr(db, "mark_not_ready",
                        lambda conn, name, err: calls["not_ready"].append(err))
    monkeypatch.setattr(sftp_import, "archive_local_file",
                        lambda p: calls["archive"].append(p))
    monkeypatch.setattr(sftp_import, "load_csv_to_mysql",
                        lambda p: config.MIN_IMPORT_ROWS)
    return calls


def _stub_ready(monkeypatch, sig=_SIG):
    """锁外就绪等待桩，返回 (date, poll) 调用记录。"""
    probes: list[tuple] = []

    def ready(d, poll=True):
        probes.append((d, poll))
        return config.remote_file_name(d), sig
    monkeypatch.setattr(sftp_import, "wait_for_remote_ready", ready)
    return probes


def test_history_date_forces_single_probe(tmp_path, monkeypatch):
    _grant_lock(monkeypatch)
    _stub_import_state(monkeypatch)
    probes = _stub_ready(monkeypatch)
    downloads = []
    local = tmp_path / "F0929720261229000000.csv"
    local.touch()
    monkeypatch.setattr(sftp_import, "download_daily_file",
                        lambda d, poll=True, sig=None: downloads.append((d, sig)) or local)

    hist = date(2026, 12, 29)
    assert sftp_import.import_file(hist, poll=True) is True
    # CLI 只传 poll 意图，由 wait_for_remote_ready 入口判定
    assert probes[-1] == (hist, True)
    assert downloads[-1] == (hist, _SIG), "锁内下载必须使用锁外观察到的签名"
    assert sftp_import.import_file(config.today(), poll=True) is True
    assert probes[-1] == (config.today(), True)
    assert config.is_poll_target(hist) is False


def test_import_file_poll_follows_business_target(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "now", lambda: FROZEN)
    monkeypatch.setattr(config, "IMPORT_DATE_OFFSET_DAYS", -1)
    _grant_lock(monkeypatch)
    _stub_import_state(monkeypatch)
    probes = _stub_ready(monkeypatch)
    local = tmp_path / "x.csv"
    local.touch()
    monkeypatch.setattr(sftp_import, "download_daily_file",
                        lambda d, poll=True, sig=None: local)

    target = config.business_target_date()
    assert sftp_import.import_file(target, poll=True) is True
    assert probes[-1] == (target, True)
    # import_file 只透传 poll 意图；非目标日由 wait_for_remote_ready 内单点判定降为单次探测
    assert sftp_import.import_file(FROZEN.date(), poll=True) is True
    assert probes[-1] == (FROZEN.date(), True)
    assert config.is_poll_target(FROZEN.date()) is False


def test_probe_outside_lock_does_not_write_db_state(monkeypatch):
    """锁外正常等待：不持锁、不写 import_log，日期仍留在补导水位。"""
    _grant_lock(monkeypatch)
    monkeypatch.setattr(db, "connection",
                        lambda: pytest.fail("锁外等待不应访问 DB"))
    monkeypatch.setattr(sftp_import, "wait_for_remote_ready",
                        lambda d, poll=True: (_ for _ in ()).throw(
                            sftp_import.RemoteFileNotReady("not ready")))
    assert sftp_import.import_file(date(2026, 12, 29)) is False


def test_probe_happens_outside_import_lock(monkeypatch, tmp_path):
    """85 分钟 stat 轮询绝不占跨容器导入锁。"""
    order = []

    def ready(d, poll=True):
        order.append("probe")
        return config.remote_file_name(d), _SIG

    @contextmanager
    def _lock():
        order.append("lock-in")
        yield True
        order.append("lock-out")

    monkeypatch.setattr(sftp_import, "wait_for_remote_ready", ready)
    monkeypatch.setattr(sftp_import.file_lock, "import_lock", _lock)
    _stub_import_state(monkeypatch)
    monkeypatch.setattr(sftp_import, "_download",
                        lambda name, size, path: order.append("download"))
    assert sftp_import.import_file(date(2026, 12, 29)) is True
    assert order == ["probe", "lock-in", "download", "lock-out"]


def test_not_ready_in_download_phase_marks_not_ready(monkeypatch):
    """锁内签名过期 / 上游未产出 = 正常等待，不累加 attempts。"""
    _grant_lock(monkeypatch)
    calls = _stub_import_state(monkeypatch)
    _stub_ready(monkeypatch)
    monkeypatch.setattr(sftp_import, "download_daily_file",
                        lambda d, poll=True, sig=None: (_ for _ in ()).throw(
                            sftp_import.RemoteFileNotReady("not ready")))
    assert sftp_import.import_file(date(2026, 12, 29)) is False
    assert calls["not_ready"] and "RemoteFileNotReady" in calls["not_ready"][0]
    assert calls["failed"] == []


def test_low_row_count_is_never_marked_done(monkeypatch, tmp_path):
    """0 行 / 全脏数据不得标 done，否则日期从补导水位永久消失。"""
    _grant_lock(monkeypatch)
    calls = _stub_import_state(monkeypatch)
    _stub_ready(monkeypatch)
    local = tmp_path / "F0929720261229000000.csv"
    local.touch()
    monkeypatch.setattr(sftp_import, "download_daily_file",
                        lambda d, poll=True, sig=None: local)
    monkeypatch.setattr(sftp_import, "load_csv_to_mysql", lambda p: 0)
    with pytest.raises(sftp_import.ImportDataSuspicious):
        sftp_import.import_file(date(2026, 12, 29))
    assert calls["done"] == [] and calls["archive"] == []
    assert calls["failed"] and "MIN_IMPORT_ROWS" in calls["failed"][0]


def test_load_phase_interrupt_marks_not_ready(monkeypatch, tmp_path):
    """组合场景：docker stop 命中 50MB 入库阶段，必须和下载阶段同口径。"""
    _grant_lock(monkeypatch)
    calls = _stub_import_state(monkeypatch)
    _stub_ready(monkeypatch)
    local = tmp_path / "F0929720261229000000.csv"
    local.touch()
    monkeypatch.setattr(sftp_import, "download_daily_file",
                        lambda d, poll=True, sig=None: local)
    monkeypatch.setattr(sftp_import, "load_csv_to_mysql",
                        lambda p: (_ for _ in ()).throw(
                            sftp_import.ImportInterrupted("收到终止信号，导入已中止")))
    assert sftp_import.import_file(date(2026, 12, 29)) is False
    assert calls["not_ready"] and "ImportInterrupted" in calls["not_ready"][0]
    assert calls["failed"] == []


def test_download_never_waits_before_window(monkeypatch):
    """窗口前直接未就绪：就绪等待本就在锁外，也不做无谓 sleep。"""
    frozen = real_datetime(2026, 12, 31, 2, 0, 0, tzinfo=config.APP_TZ)
    monkeypatch.setattr(config, "now", lambda: frozen)
    monkeypatch.setattr(config, "today", lambda: frozen.date())
    monkeypatch.setattr(sftp_import, "_interruptible_sleep",
                        lambda s: pytest.fail("窗口前不应等待"))
    sftp_import.reset_shutdown()
    with pytest.raises(sftp_import.RemoteFileNotReady, match="未到生成窗口"):
        sftp_import.download_daily_file(config.today(), poll=True)


def test_lock_contention_is_explicit(monkeypatch):
    """锁竞争抛专用异常，供编排层用退出码 75 区分。"""
    _grant_lock(monkeypatch, acquired=False)
    _stub_ready(monkeypatch)
    with pytest.raises(sftp_import.ImportLockContended):
        sftp_import.import_file(date(2026, 12, 29))


def test_mysql_lock_backend_uses_advisory_lock(monkeypatch):
    """多主机部署后端：GET_LOCK 抢占、临界区持同一连接、退出 RELEASE_LOCK。"""
    sink = []
    monkeypatch.setattr(config, "IMPORT_LOCK_BACKEND", "mysql")
    monkeypatch.setattr(db, "connection", lambda: RecConn(sink, fetchone=(1,)))
    with file_lock.import_lock() as acquired:
        assert acquired is True
    sqls = [sql for sql, _ in sink]
    assert any("GET_LOCK" in s and "0" in s for s in sqls)
    assert any("RELEASE_LOCK" in s for s in sqls)


def test_mysql_lock_backend_reports_contention(monkeypatch):
    """GET_LOCK 返回 0 = 另一进程持锁，不执行 RELEASE_LOCK（不误放别人的锁）。"""
    sink = []
    monkeypatch.setattr(config, "IMPORT_LOCK_BACKEND", "mysql")
    monkeypatch.setattr(db, "connection", lambda: RecConn(sink, fetchone=(0,)))
    with file_lock.import_lock() as acquired:
        assert acquired is False
    assert not any("RELEASE_LOCK" in sql for sql, _ in sink)


def test_import_lock_is_exclusive(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "LOCAL_INCOMING_DIR", tmp_path / "incoming")
    (tmp_path / "incoming").mkdir()
    with file_lock.import_lock() as first:
        assert first is True
        with file_lock.import_lock() as second:
            assert second is False
    with file_lock.import_lock() as third:
        assert third is True


# ------------------------------------------------------------------ 中断 / 会话 / 本地清理
def test_interruptible_sleep_raises_on_shutdown():
    sftp_import.reset_shutdown()
    assert not sftp_import._shutdown.is_set()
    sftp_import.request_shutdown()
    with pytest.raises(sftp_import.ImportInterrupted):
        sftp_import._interruptible_sleep(3600)
    sftp_import.reset_shutdown()


def test_download_stops_polling_on_shutdown(monkeypatch):
    """SIGTERM 后不必等满 85 分钟轮询窗口，协作式取消立即生效。"""
    sftp_import.reset_shutdown()
    monkeypatch.setattr(config, "window_bounds", lambda d: None)
    monkeypatch.setattr(sftp_import, "remote_stat", lambda name: None)
    sftp_import.request_shutdown()
    with pytest.raises(sftp_import.ImportInterrupted):
        sftp_import.download_daily_file(date(2026, 12, 29), poll=True)
    sftp_import.reset_shutdown()


def test_import_file_marks_not_ready_on_interrupt(monkeypatch):
    """docker stop / 滚动重启命中下载阶段，不得累加 attempts 把日期挤出水位。"""
    _grant_lock(monkeypatch)
    calls = _stub_import_state(monkeypatch)
    _stub_ready(monkeypatch)
    monkeypatch.setattr(sftp_import, "download_daily_file",
                        lambda d, poll=True, sig=None: (_ for _ in ()).throw(
                            sftp_import.ImportInterrupted("收到终止信号")))
    assert sftp_import.import_file(date(2026, 12, 29)) is False
    assert calls["not_ready"] and "ImportInterrupted" in calls["not_ready"][0]
    assert calls["failed"] == []


def test_cleanup_removes_stale_part(tmp_path, monkeypatch):
    incoming = tmp_path / "incoming"
    archive = tmp_path / "archive"
    incoming.mkdir()
    archive.mkdir()
    monkeypatch.setattr(config, "LOCAL_INCOMING_DIR", incoming)
    monkeypatch.setattr(config, "LOCAL_ARCHIVE_DIR", archive)
    monkeypatch.setattr(config, "now", lambda: FROZEN)
    old = incoming / "F0929720261229000000.csv.part"
    fresh = incoming / "F0929720261230000000.csv.part"
    old.touch()
    fresh.touch()
    old_ts = FROZEN.timestamp() - (config.KEEP_LOCAL_FILES_DAYS + 2) * 86400
    os.utime(old, (old_ts, old_ts))
    assert sftp_import.cleanup_local_files() == 1
    assert not old.exists() and fresh.exists()


def test_cleanup_clock_is_frozen_with_config(monkeypatch, tmp_path):
    """本地 mtime 阈值跟随 config 时钟。"""
    incoming = tmp_path / "incoming"
    incoming.mkdir()
    monkeypatch.setattr(config, "LOCAL_INCOMING_DIR", incoming)
    monkeypatch.setattr(config, "LOCAL_ARCHIVE_DIR", tmp_path / "archive")
    monkeypatch.setattr(config, "now", lambda: FROZEN)
    p = incoming / "junk.part"
    p.touch()
    old_ts = FROZEN.timestamp() - (config.KEEP_LOCAL_FILES_DAYS + 1) * 86400
    os.utime(p, (old_ts, old_ts))
    assert sftp_import.cleanup_local_files() == 1
