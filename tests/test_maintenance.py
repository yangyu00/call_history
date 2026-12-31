"""清理闭环：抢占、成功落库、失败落库、force、水位跳过、独立清理循环、状态摘要。"""
from __future__ import annotations

import threading
from datetime import date

import pytest

from call_history import config, db, maintenance, sftp_import


def test_skipped_when_slot_not_claimed(monkeypatch):
    monkeypatch.setattr(db, "claim_cleanup_slot", lambda d, force=False: False)
    monkeypatch.setattr(db, "purge_expired", lambda **kw: pytest.fail("不应执行清理"))
    got = maintenance.maybe_cleanup()
    assert "skipped" in got


def test_success_records_result_and_cutoff(monkeypatch):
    calls = []
    monkeypatch.setattr(db, "claim_cleanup_slot",
                        lambda d, force=False: calls.append(("claim", d, force)) or True)
    monkeypatch.setattr(db, "last_cleanup_cutoff", lambda: None)
    monkeypatch.setattr(db, "purge_expired",
                        lambda skip_cutoff=None: (1500000, date(2026, 6, 30)))
    monkeypatch.setattr(sftp_import, "cleanup_local_files", lambda: 3)
    monkeypatch.setattr(db, "reset_stale_running",
                        lambda: pytest.fail("僵死复位不应挂在清理槽位上"))
    monkeypatch.setattr(db, "record_cleanup_result",
                        lambda d, **kw: calls.append(("record", d, kw)))

    got = maintenance.maybe_cleanup(force=True)
    assert got["deleted"] == 1500000
    assert got["removed_local_files"] == 3
    assert "reset_stale" not in got
    assert got["seconds"] >= 0
    assert calls[0] == ("claim", config.today(), True)
    record_kind, record_day, kw = calls[1]
    assert record_kind == "record" and record_day == config.today()
    assert kw["deleted"] == 1500000 and kw["error"] is None
    assert kw["cutoff"] == date(2026, 6, 30)
    assert "stale" not in kw


def test_non_force_passes_waterline_to_purge(monkeypatch):
    """daemon 轮次把上次水位传给 purge，避免重复扫 100 张表；force 忽略跳过。"""
    cutoff = date(2026, 6, 30)
    seen = []
    monkeypatch.setattr(db, "claim_cleanup_slot", lambda d, force=False: True)
    monkeypatch.setattr(db, "last_cleanup_cutoff", lambda: cutoff)
    monkeypatch.setattr(db, "purge_expired",
                        lambda skip_cutoff=None: seen.append(skip_cutoff) or (0, cutoff))
    monkeypatch.setattr(sftp_import, "cleanup_local_files", lambda: 0)
    monkeypatch.setattr(db, "record_cleanup_result", lambda d, **kw: None)
    maintenance.maybe_cleanup()
    maintenance.maybe_cleanup(force=True)
    assert seen == [cutoff, None]


def test_failure_records_error_and_reraises(monkeypatch):
    calls = []
    monkeypatch.setattr(db, "claim_cleanup_slot", lambda d, force=False: True)
    monkeypatch.setattr(db, "last_cleanup_cutoff", lambda: None)
    monkeypatch.setattr(db, "purge_expired",
                        lambda **kw: (_ for _ in ()).throw(RuntimeError("db gone")))
    monkeypatch.setattr(db, "record_cleanup_result",
                        lambda d, **kw: calls.append(kw))
    with pytest.raises(RuntimeError, match="db gone"):
        maintenance.maybe_cleanup()
    assert "RuntimeError: db gone" in calls[0]["error"]
    assert calls[0]["deleted"] == 0
    assert "cutoff" not in calls[0], "失败不得推进清理水位"


def test_cleanup_loop_is_throttled_and_interruptible(monkeypatch):
    """清理循环低频唤醒，异常不打断自身，停止事件使其立即退出。"""
    stop = threading.Event()
    waits, calls = [], []

    def fake_wait(seconds):
        waits.append(seconds)
        stop.set()
        return True

    monkeypatch.setattr(stop, "wait", fake_wait)
    monkeypatch.setattr(maintenance, "maybe_cleanup",
                        lambda: calls.append(1) or {"skipped": "already done"})
    monkeypatch.setattr(db, "reset_stale_running", lambda: 0)
    monkeypatch.setattr(db, "record_stale_reset", lambda count: None)
    maintenance.run_cleanup_loop(stop, interval=config.IDLE_POLL_INTERVAL_SECONDS,
                                max_rounds=3)
    assert calls == [1]
    assert waits == [config.IDLE_POLL_INTERVAL_SECONDS]


def test_cleanup_loop_survives_cleanup_errors(monkeypatch):
    calls = []
    monkeypatch.setattr(maintenance, "maybe_cleanup",
                        lambda: calls.append(1) or (_ for _ in ()).throw(
                            RuntimeError("purge failed")))
    monkeypatch.setattr(db, "reset_stale_running", lambda: 0)
    monkeypatch.setattr(db, "record_stale_reset", lambda count: None)
    maintenance.run_cleanup_loop(threading.Event(), interval=0, max_rounds=3)
    assert len(calls) == 3


def test_cleanup_loop_resets_stale_each_round(monkeypatch):
    """僵死复位不受「当日清理抢到槽」限制，每低频轮次都跑，且失败不打断循环。"""
    resets, rounds, written = [], [], []
    monkeypatch.setattr(db, "reset_stale_running", lambda: resets.append(1) or 2)
    monkeypatch.setattr(db, "record_stale_reset",
                        lambda count: written.append(count))
    monkeypatch.setattr(maintenance, "maybe_cleanup",
                        lambda: rounds.append(1) or {"skipped": "already done"})
    maintenance.run_cleanup_loop(threading.Event(), interval=0, max_rounds=3)
    assert len(resets) == 3 and len(rounds) == 3
    assert written == [2, 2, 2], "每轮复位结果都应写回 ops_log 供 /ops/status 观测"


def test_cleanup_loop_survives_stale_reset_failure(monkeypatch):
    """复位或其写回失败都不影响清理闭环本身。"""
    rounds = []
    monkeypatch.setattr(db, "reset_stale_running",
                        lambda: (_ for _ in ()).throw(RuntimeError("db gone")))
    monkeypatch.setattr(maintenance, "maybe_cleanup",
                        lambda: rounds.append(1) or {"skipped": "already done"})
    maintenance.run_cleanup_loop(threading.Event(), interval=0, max_rounds=3)
    assert len(rounds) == 3


def test_describe_reports_last_result(monkeypatch):
    status = {"state": "ok", "last_cleanup_date": "2026-12-30",
              "last_cleanup_cutoff": "2026-06-30", "seconds": 42,
              "deleted": 10, "removed_local_files": 1, "reset_stale": 0, "error": None}
    monkeypatch.setattr(db, "cleanup_status", lambda: status)
    text = maintenance.describe()
    assert "清理完成" in text and "42s" in text and "删除记录=10" in text
    assert "水位=2026-06-30" in text

    status["state"] = "error"
    status["error"] = "boom"
    assert "清理状态=error" in maintenance.describe()
