"""数据访问层：DDL、查询并发与 SQL、import_log 状态机、补导水位、清理、运维状态。"""
from __future__ import annotations

import asyncio
import inspect
import queue
import threading
import time
from datetime import date, datetime, timedelta

import pytest

from call_history import config, db
from tests.fakes import RecConn


def test_init_schema_generates_no_redundant_date_column(monkeypatch):
    sink = []
    monkeypatch.setattr(db, "connection", lambda: RecConn(sink, fetchone=(1,)))
    db.init_schema()
    create_shards = [sql for sql, _ in sink if "CREATE TABLE IF NOT EXISTS" in sql]
    shard_ddls = [sql for sql in create_shards if "`phone_number`" in sql]
    assert len(shard_ddls) == config.SHARD_COUNT
    for sql in shard_ddls:
        assert "`call_date`" not in sql
        assert "uk_phone_serial" in sql
        assert "(`phone_number`, `call_serial`)" in sql
        assert "`idx_serial`" in sql
    log_ddl = next(sql for sql in create_shards if "`import_log`" in sql)
    assert "`attempts`" in log_ddl


def test_query_sql_orders_by_serial_desc_and_limits(monkeypatch):
    sink = []
    monkeypatch.setattr(db, "connection", lambda: RecConn(sink))
    phone, serials = db.query_one("13734384951")
    sql, args = sink[0]
    assert "ORDER BY `call_serial` DESC" in sql
    assert f"LIMIT {config.QUERY_LIMIT}" in sql
    assert args == (phone,)
    assert serials == []
    assert config.QUERY_LIMIT > 0
    assert config.QUERY_WORKERS <= config.POOL_SIZE


def test_query_serials_is_async_and_single_layer():
    """查询并发为 await + 显式执行器单层限流，worker 数恰为 QUERY_WORKERS。"""
    assert inspect.iscoroutinefunction(db.query_serials)
    executor = db.get_query_executor()
    assert executor._max_workers == config.QUERY_WORKERS
    assert db.get_query_executor() is executor  # 懒加载只建一次
    assert "run_in_executor" in inspect.getsource(db.query_serials)
    assert config.query_queue_size() > 0
    assert executor._capacity == config.QUERY_WORKERS + config.query_queue_size()
    assert executor._slots.acquire(blocking=False)  # 空闲时应能拿到名额
    executor._slots.release()


def test_query_busy_when_queue_full(monkeypatch):
    """在途容量满载明确拒绝，而不是让 504 之后的线程任务继续堆积。"""
    class FullExecutor:
        def submit(self, *args, **kwargs):
            raise queue.Full()

    monkeypatch.setattr(db, "get_query_executor", lambda: FullExecutor())
    with pytest.raises(db.QueryBusy, match="在途容量已满"):
        asyncio.run(db.query_serials(["13734384951"]))


def test_bounded_executor_rejects_full_without_blocking():
    """真实执行器满载必须非阻塞拒绝，否则 submit 的阻塞 put 会卡住事件循环。"""
    executor = db._BoundedExecutor(max_workers=1, queue_size=1)
    gate = threading.Event()
    running = executor.submit(lambda: gate.wait(5))
    queued = executor.submit(lambda: None)
    started = time.monotonic()
    with pytest.raises(queue.Full):
        executor.submit(lambda: None)
    assert time.monotonic() - started < 0.5, "满载 submit 不得阻塞"
    gate.set()
    running.result(timeout=5)
    queued.result(timeout=5)
    # Future 完成后名额释放，执行器可继续接单
    executor.submit(lambda: None).result(timeout=5)
    executor.shutdown(wait=True)


def test_query_serials_full_executor_returns_busy_promptly(monkeypatch):
    """组合回归：执行器满载时 API 侧的 wait_for 仍能按时拿到 QueryBusy。"""
    executor = db._BoundedExecutor(max_workers=1, queue_size=1)
    monkeypatch.setattr(db, "get_query_executor", lambda: executor)
    gate = threading.Event()
    executor.submit(lambda: gate.wait(5))   # 占住唯一 worker
    executor.submit(lambda: None)           # 占住唯一队列位

    async def go():
        started = time.monotonic()
        try:
            await asyncio.wait_for(db.query_serials(["13734384951"]), timeout=0.5)
        except db.QueryBusy:
            return time.monotonic() - started
        return -1.0

    elapsed = asyncio.run(go())
    gate.set()
    executor.shutdown(wait=True)
    assert 0 <= elapsed < 0.5, "满载不得把事件循环拖到 wait_for 超时之后"


def test_query_serials_dedups_and_orders(monkeypatch):
    seen: list[str] = []

    def fake_one(phone):
        seen.append(phone)
        return phone, [f"{phone}-new", f"{phone}-old"]

    monkeypatch.setattr(db, "query_one", fake_one)
    result = asyncio.run(db.query_serials(["13734384951", "13734384951", " 13658622721 "]))
    assert seen == ["13734384951", "13658622721"]
    assert result == {
        "13734384951": ["13734384951-new", "13734384951-old"],
        "13658622721": ["13658622721-new", "13658622721-old"],
    }


def test_query_serials_empty():
    assert asyncio.run(db.query_serials([])) == {}
    assert asyncio.run(db.query_serials(["", "  "])) == {}


def test_mark_start_is_cas_and_never_downgrades_done():
    sink = []
    assert db.mark_start(RecConn(sink, fetchone=("running",)),
                         "F0929720261229000000.csv", date(2026, 12, 29)) is True
    sql = sink[0][0]
    assert "ON DUPLICATE KEY UPDATE" in sql
    assert "IF(`status`='done'" in sql
    assert sql.index("`status`=IF(") > sql.index("`started_at`=IF(")

    sink2 = []
    assert db.mark_start(RecConn(sink2, fetchone=("done",)),
                         "F0929720261229000000.csv", date(2026, 12, 29)) is False


def test_mark_start_writes_wall_clock():
    sink: list = []
    conn = RecConn(sink, fetchone=("running",))
    assert db.mark_start(conn, "x.csv", date(2026, 12, 29)) is True
    sql, args = sink[0]
    assert "NOW()" not in sql
    assert isinstance(args[2], datetime) and isinstance(args[3], datetime)
    assert args[2].tzinfo is None and args[3].tzinfo is None


def test_mark_failed_only_from_running_and_counts_attempt():
    sink = []
    db.mark_failed(RecConn(sink), "x.csv", "boom")
    sql = sink[0][0]
    assert "AND `status`='running'" in sql
    assert "AND `status`<>'done'" not in sql
    assert "`attempts`=`attempts`+1" in sql


def test_mark_not_ready_does_not_count_attempts():
    """正常等待上游不得污染「连续失败次数」。"""
    sink = []
    db.mark_not_ready(RecConn(sink), "x.csv", "RemoteFileNotReady: not ready")
    sql, args = sink[0]
    assert "`status`='not_ready'" in sql
    assert "AND `status`='running'" in sql
    assert "`attempts`" not in sql
    assert "NOW()" not in sql


def test_pending_dates_keeps_not_ready(monkeypatch):
    today = config.today()
    rows = [(today - timedelta(days=1), "not_ready", 0)]
    monkeypatch.setattr(db, "connection", lambda: RecConn([], fetchall=rows))
    assert today - timedelta(days=1) in db.pending_dates(today - timedelta(days=1), today)


def test_mark_done_never_overwrites_done():
    sink = []
    db.mark_done(RecConn(sink), "x.csv", 10)
    assert "AND `status`<>'done'" in sink[0][0]


def test_pending_dates_orders_by_least_recent_attempt(monkeypatch):
    """长期 not_ready 每轮都被尝试，排序须把它排后，避免占满名额饿死别的日期。"""
    today = config.today()
    d0, d1, d2, d3 = [today - timedelta(days=i) for i in (4, 3, 2, 1)]
    wall = datetime(2026, 12, 31, 9, 0, 0)
    rows = [
        (d0, "not_ready", 0, wall),
        (d1, "failed", 1, wall - timedelta(days=1)),
        (d2, "not_ready", 0, wall - timedelta(days=3)),
        (today, "done", 0, wall),
        # d3 无记录：从未尝试过
    ]
    monkeypatch.setattr(db, "connection", lambda: RecConn([], fetchall=rows))
    assert db.pending_dates(d0, d3) == [d3, d2, d1, d0]


def test_pending_dates_cap_is_configurable(monkeypatch):
    today = config.today()
    since = today - timedelta(days=1)
    rows = [(today - timedelta(days=1), "failed", 2)]
    monkeypatch.setattr(db, "connection", lambda: RecConn([], fetchall=rows))
    assert today - timedelta(days=1) in db.pending_dates(since, today, max_attempts=3)
    assert today - timedelta(days=1) not in db.pending_dates(since, today, max_attempts=2)


def test_pending_dates_skips_exhausted_failed(monkeypatch):
    today = config.today()
    since = today - timedelta(days=3)
    rows = [
        (today - timedelta(days=2), "failed", config.MAX_IMPORT_ATTEMPTS),
        (today - timedelta(days=1), "failed", 1),
        (today, "done", 0),
    ]
    monkeypatch.setattr(db, "connection", lambda: RecConn([], fetchall=rows))
    got = db.pending_dates(since, today)
    assert today - timedelta(days=2) not in got
    assert today - timedelta(days=1) in got
    assert today not in got
    assert today - timedelta(days=3) in got


def test_reset_stale_running(monkeypatch):
    sink = []
    monkeypatch.setattr(db, "connection", lambda: RecConn(sink))
    db.reset_stale_running()
    sql, args = sink[0]
    assert "AND `started_at` < %s" in sql
    assert "WHERE `status`='running'" in sql
    assert "`attempts`=`attempts`+1" in sql
    assert "NOW()" not in sql
    assert len(args) == 2 and all(isinstance(a, datetime) for a in args)
    assert args[0] - args[1] == timedelta(seconds=config.STALE_RUNNING_SECONDS)


def test_purge_condition_uses_serial_cutoff(monkeypatch):
    sink = []
    conn = RecConn(sink)
    monkeypatch.setattr(db, "connection", lambda: conn)

    total, cutoff = db.purge_expired()
    assert total == 0
    delete_sqls = [sql for sql, _ in sink if sql.startswith("DELETE FROM `call_record_")]
    assert len(delete_sqls) == config.SHARD_COUNT
    for sql in delete_sqls:
        assert "WHERE `call_serial` < %s" in sql
        assert "AND LEFT(`call_serial`,8) < %s" in sql
        assert f"LIMIT {config.DELETE_BATCH_SIZE}" in sql
    assert any("DELETE FROM `import_log` WHERE `call_date` < %s" in sql
               for sql, _ in sink)
    assert cutoff == config.today() - timedelta(days=config.RETENTION_DAYS)


def test_purge_skips_when_cutoff_not_advanced(monkeypatch):
    """水位已覆盖本次 cutoff：跳过 100 张表扫描，但 import_log 清理不能跟着跳过。"""
    sink = []
    conn = RecConn(sink)
    monkeypatch.setattr(db, "connection", lambda: conn)
    cutoff = config.today() - timedelta(days=config.RETENTION_DAYS)
    total, got_cutoff = db.purge_expired(skip_cutoff=cutoff)
    assert total == 0 and got_cutoff == cutoff
    assert not [sql for sql, _ in sink if sql.startswith("DELETE FROM `call_record_")]
    assert any("DELETE FROM `import_log` WHERE `call_date` < %s" in sql
               for sql, _ in sink)

    # 水位落后一天则正常执行 100 张表的扫描
    sink2 = []
    monkeypatch.setattr(db, "connection", lambda: RecConn(sink2))
    db.purge_expired(skip_cutoff=cutoff - timedelta(days=1))
    assert len([sql for sql, _ in sink2
                if sql.startswith("DELETE FROM `call_record_")]) == config.SHARD_COUNT


def test_purge_uses_waterline_as_lower_bound(monkeypatch):
    """水位落后时只扫「上次水位日 → 本次 cutoff」新增区间，不重复扫已清理区间。"""
    sink = []
    monkeypatch.setattr(db, "connection", lambda: RecConn(sink))
    cutoff = config.today() - timedelta(days=config.RETENTION_DAYS)
    prev = cutoff - timedelta(days=3)
    db.purge_expired(skip_cutoff=prev)
    sqls = [sql for sql, args in sink if sql.startswith("DELETE FROM `call_record_")]
    assert len(sqls) == config.SHARD_COUNT
    for sql in sqls:
        assert "`call_serial` >= %s AND `call_serial` < %s" in sql
    args = next(args for sql, args in sink if sql.startswith("DELETE FROM `call_record_"))
    assert args == (config.serial_date_str(prev), config.serial_cutoff(cutoff),
                    config.serial_date_str(cutoff))


def test_purge_waterline_lower_bound_keeps_zero_padded_serial(monkeypatch):
    """水位推进一天时，水位日当天（后缀全 0 且短于补零阈值）的行必须仍可删。

    回归点：下界若误用 serial_cutoff(prev)（日期 + 24 个 0），这行会被排除在
    扫描区间外，且后续水位只增不减，永久滞留过期数据。
    """
    sink = []
    monkeypatch.setattr(db, "connection", lambda: RecConn(sink))
    cutoff = config.today() - timedelta(days=config.RETENTION_DAYS)
    prev = cutoff - timedelta(days=1)
    db.purge_expired(skip_cutoff=prev)
    args = next(a for sql, a in sink if sql.startswith("DELETE FROM `call_record_"))
    lower, threshold, cutoff_str = args
    row = config.serial_date_str(prev) + "0" * 15
    assert row[:config.SERIAL_DATE_LEN] < cutoff_str and row < threshold
    assert row >= lower, "水位下界必须只按 8 位日期前缀切分"
    assert lower == config.serial_date_str(prev)


def test_last_cleanup_cutoff_reads_ops_log(monkeypatch):
    cutoff = config.today() - timedelta(days=config.RETENTION_DAYS)
    monkeypatch.setattr(db, "connection",
                        lambda: RecConn([], fetchone=(cutoff,)))
    assert db.last_cleanup_cutoff() == cutoff
    monkeypatch.setattr(db, "connection", lambda: RecConn([], fetchone=None))
    assert db.last_cleanup_cutoff() is None


def test_import_log_clock_is_python_side():
    from pathlib import Path
    src = (Path(config.BASE_DIR) / "call_history/db.py").read_text(encoding="utf-8")
    assert "NOW()" not in src
    assert "config.now_naive()" in src


# ------------------------------------------------------------------ attempts / ops_log
def test_mark_done_resets_attempts():
    """成功后清零，attempts 才是名实相符的「连续失败次数」。"""
    sink = []
    db.mark_done(RecConn(sink), "x.csv", 10)
    assert "`attempts`=0" in sink[0][0]
    assert "AND `status`<>'done'" in sink[0][0]


def test_init_schema_creates_ops_log_once(monkeypatch):
    sink = []
    monkeypatch.setattr(db, "connection", lambda: RecConn(sink, fetchone=(1,)))
    db.init_schema()
    assert any("CREATE TABLE IF NOT EXISTS `ops_log`" in sql for sql, _ in sink)
    assert any("INSERT IGNORE INTO `ops_log`" in sql for sql, _ in sink)


class _ClaimConn:
    """让 UPDATE 的 rowcount 可控，用于验证 CAS 抢占结果。"""
    def __init__(self, sink, rowcount):
        self.sink, self.rowcount, self.commits = sink, rowcount, 0

    def cursor(self):
        outer = self

        class Cur:
            rowcount = 0

            def execute(self, sql, args=None):
                outer.sink.append((sql, args))
                if sql.lstrip().upper().startswith("UPDATE"):
                    Cur.rowcount = outer.rowcount
                else:
                    Cur.rowcount = 0

            def __enter__(self): return self
            def __exit__(self, *a): return False

        return Cur()

    def commit(self): self.commits += 1
    def __enter__(self): return self
    def __exit__(self, *a): return False


def test_claim_cleanup_slot_is_cas(monkeypatch):
    sink = []
    monkeypatch.setattr(db, "connection", lambda: _ClaimConn(sink, 1))
    assert db.claim_cleanup_slot(date(2026, 12, 30)) is True
    sql, args = next((s, a) for s, a in sink if "UPDATE `ops_log`" in s)
    assert "`last_cleanup_error` <> 'running'" in sql
    assert "`cleanup_started_at` < %s" in sql
    assert "OR `last_cleanup_date` < %s" in sql
    assert "`last_cleanup_error` IS NOT NULL" in sql, "失败后应能按低频间隔自动重试"
    assert args[3] == 0 and args[4] == date(2026, 12, 30)

    sink2 = []
    monkeypatch.setattr(db, "connection", lambda: _ClaimConn(sink2, 0))
    assert db.claim_cleanup_slot(date(2026, 12, 30)) is False


def test_claim_cleanup_force_still_respects_running(monkeypatch):
    sink = []
    monkeypatch.setattr(db, "connection", lambda: _ClaimConn(sink, 1))
    assert db.claim_cleanup_slot(date(2026, 12, 30), force=True) is True
    sql, args = next((s, a) for s, a in sink if "UPDATE `ops_log`" in s)
    # force 只影响「日期是否已到今天」，不绕过 running 保护
    assert "`last_cleanup_error` <> 'running'" in sql
    assert args[3] == 1


def test_record_cleanup_result_and_status(monkeypatch):
    sink = []
    monkeypatch.setattr(db, "connection", lambda: RecConn(sink))
    cutoff = date(2026, 6, 30)
    db.record_cleanup_result(date(2026, 12, 30), deleted=123, removed=2,
                             seconds=42, error=None, cutoff=cutoff)
    sql, args = sink[0]
    assert "`last_cleanup_seconds`=%s" in sql
    assert "`last_cleanup_error`=%s" in sql
    assert "`last_cleanup_cutoff`=COALESCE(%s, `last_cleanup_cutoff`)" in sql
    assert "`last_cleanup_stale`" not in sql, "复位计数由清理线程单点写入"
    assert args[1] == cutoff
    assert args[4:7] == (42, None, date(2026, 12, 30))

    row = (config.today(), cutoff, None, None, 123, 2, 1, 42, None)
    monkeypatch.setattr(db, "connection", lambda: RecConn([], fetchone=row))
    status = db.cleanup_status()
    assert status["state"] == "ok"
    assert status["deleted"] == 123
    assert status["seconds"] == 42
    assert status["last_cleanup_cutoff"] == "2026-06-30"
    assert status["due"] is False

    monkeypatch.setattr(db, "connection", lambda: RecConn([], fetchone=None))
    assert db.cleanup_status() == {"state": "never"}


def test_record_stale_reset_writes_single_row(monkeypatch):
    """清理线程每轮的复位结果单独写 ops_log，不被清理结果覆盖。"""
    sink = []
    monkeypatch.setattr(db, "connection", lambda: RecConn(sink))
    db.record_stale_reset(3)
    sql, args = sink[0]
    assert "UPDATE `ops_log` SET `last_cleanup_stale`=%s WHERE `id`=1" in sql
    assert args == (3,)


def test_import_status_aggregates_and_flags_exhausted(monkeypatch):
    """静默漏导需要发现出口：状态分布、真失败、attempts 触顶与低行数 done。"""
    cap = config.MAX_IMPORT_ATTEMPTS
    rows = [
        ("F0929720261229000000.csv", date(2026, 12, 29), "done", 0, None,
         config.MIN_IMPORT_ROWS),
        ("F0929720261230000000.csv", date(2026, 12, 30), "not_ready", 0, None, 0),
        ("F0929720261231000000.csv", date(2026, 12, 31), "failed", cap,
         "sftp auth failed", 0),
        ("F0929720260101000000.csv", date(2026, 1, 1), "failed", 1, "db gone", 0),
        ("F0929720260102000000.csv", date(2026, 1, 2), "done", 0, None, 0),
    ]
    monkeypatch.setattr(db, "connection", lambda: RecConn([], fetchall=rows))
    got = db.import_status()
    assert got["states"] == {"done": 2, "not_ready": 1, "failed": 2}
    assert got["max_import_attempts"] == cap
    assert got["min_import_rows"] == config.MIN_IMPORT_ROWS
    assert [x["call_date"] for x in got["exhausted"]] == ["2026-12-31"]
    assert [x["attempts"] for x in got["recent_failures"]] == [cap, 1]
    assert "sftp auth failed" in got["recent_failures"][0]["error"]
    assert [x["call_date"] for x in got["suspicious"]] == ["2026-01-02"]


# ------------------------------------------------------------------ 触顶冷却 / 过载收尾
def test_pending_dates_cooldown_recovers_exhausted(monkeypatch):
    """触顶日期过冷却期后自动回到水位；冷却期内仍排除，无需人工 --date 逐日补。"""
    today = config.today()
    since = today - timedelta(days=3)
    cooled = today - timedelta(days=2)
    hot = today - timedelta(days=1)
    old = config.now_naive() - timedelta(seconds=config.ATTEMPT_COOLDOWN_SECONDS + 60)
    fresh = config.now_naive()
    rows = [
        (cooled, "failed", config.MAX_IMPORT_ATTEMPTS, old, old),
        (hot, "failed", config.MAX_IMPORT_ATTEMPTS, fresh, fresh),
    ]
    monkeypatch.setattr(db, "connection", lambda: RecConn([], fetchall=rows))
    got = db.pending_dates(since, today)
    assert cooled in got
    assert hot not in got
    assert today in got and today - timedelta(days=3) in got


def test_query_serials_cancels_submitted_tasks_on_busy(monkeypatch):
    """过载拒绝时收尾已提交 Future：不能把丢弃的任务留在后台占线程/连接。"""
    executor = db._BoundedExecutor(max_workers=1, queue_size=3)
    monkeypatch.setattr(db, "get_query_executor", lambda: executor)
    gate = threading.Event()
    executor.submit(lambda: gate.wait(3))  # 占住唯一 worker，剩余 3 个名额
    started = []

    def slow(phone):
        started.append(phone)
        return phone, []

    monkeypatch.setattr(db, "query_one", slow)
    with pytest.raises(db.QueryBusy):
        asyncio.run(db.query_serials(["111", "222", "333", "444"]))
    gate.set()
    executor.shutdown(wait=True)
    assert started == [], "已提交但被丢弃的查询不得继续在后台执行"


def test_query_serials_cancels_siblings_when_one_query_fails(monkeypatch):
    """单点查询失败时 gather 不取消兄弟任务，需显式收尾。

    用不真正跑线程的 Future 桩观察取消行为，避免线程调度竞态。
    """
    import concurrent.futures as cf

    created = []

    def fake_submit(fn, /, *args, **kwargs):
        future = cf.Future()
        created.append(future)
        return future

    executor = db._BoundedExecutor(max_workers=1, queue_size=4)
    monkeypatch.setattr(db, "get_query_executor", lambda: executor)
    monkeypatch.setattr(executor, "submit", fake_submit)

    async def go():
        task = asyncio.create_task(db.query_serials(["111", "222", "333"]))
        await asyncio.sleep(0.02)  # 等 query_serials 完成提交
        assert len(created) == 3
        created[0].set_exception(RuntimeError("db down"))
        await task

    with pytest.raises(RuntimeError, match="db down"):
        asyncio.run(go())
    assert all(f.cancelled() for f in created[1:]), "兄弟 Future 应被显式取消"
    executor.shutdown(wait=True)
