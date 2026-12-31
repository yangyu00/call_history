"""配置层：文件名/分片规则、时钟与窗口、offset 一致性、启动期校验、配置真源。"""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta

import pytest

from call_history import config


def test_remote_file_name_and_call_date_from_name():
    assert config.remote_file_name(date(2026, 12, 29)) == "F0929720261229000000.csv"
    assert config.call_date_from_name("F0929720261229000000.csv") == date(2026, 12, 29)
    assert config.call_date_from_name("F0929720261229000001.csv") is None
    assert config.call_date_from_name("F0929720261229000000.txt") is None
    assert config.call_date_from_name("F0929720261340000000.csv") is None  # 非法日期


def test_shard_distribution():
    phones = [f"13{str(i).zfill(9)}" for i in range(10000)]
    buckets = [0] * config.SHARD_COUNT
    for p in phones:
        buckets[config.shard_of(p)] += 1
        assert config.table_of(p).startswith(config.TABLE_PREFIX)
    assert min(buckets) > 0
    assert max(buckets) / min(buckets) < 2


def test_shard_fallback_for_non_numeric():
    assert 0 <= config.shard_of("abc-xyz") < config.SHARD_COUNT
    assert 0 <= config.shard_of("") < config.SHARD_COUNT


def test_serial_date_str_and_of():
    assert config.serial_date_str(date(2026, 12, 29)) == "20261229"
    assert config.serial_date_of("20261228084183632081783") == "20261228"
    assert config.serial_date_of("20261341084183632081783") is None
    assert config.serial_date_of("abc") is None


def test_serial_cutoff_range_condition_alone_would_misdelete():
    """cutoff 当天但后缀全 0 的长流水号会被单条件误删，故 purge 必须有语义兜底。"""
    cutoff = date(2026, 6, 30)
    threshold = config.serial_cutoff(cutoff)
    cutoff_str = config.serial_date_str(cutoff)
    assert threshold == "20260630" + "0" * config.SERIAL_PAD_LEN

    samples = [
        "20260101084183632081783",
        "2026062918292303002289164",
        "2026063000000000000000001",
        "2026063013522041120871905",
        "20261228084183632081783",
    ]
    for s in samples:
        assert (s < threshold) == (s[:8] < cutoff_str), s

    edge = "20260630" + "0" * 20
    assert edge < threshold, "单靠范围条件会误删它 —— 必须靠第二条件兜住"
    assert (edge < threshold and edge[:config.SERIAL_DATE_LEN] < cutoff_str) is False


def test_serial_desc_orders_by_date_then_time():
    serials = [
        "20261228084183632081783", "2026122818292303002289164",
        "202612271835330822985075", "2026122913522041120871905",
    ]
    assert sorted(serials, reverse=True) == [
        "2026122913522041120871905", "2026122818292303002289164",
        "20261228084183632081783", "202612271835330822985075",
    ]


def test_window_aligned_to_generation_time():
    assert re.fullmatch(r"\d{2}:\d{2}", config.WINDOW_START)
    assert re.fullmatch(r"\d{2}:\d{2}", config.WINDOW_END)
    assert config.window_start_time() < config.window_end_time()
    assert config.POLL_INTERVAL_SECONDS > 0
    assert isinstance(config.IMPORT_DATE_OFFSET_DAYS, int)
    assert abs(config.IMPORT_DATE_OFFSET_DAYS) <= config.CATCHUP_DAYS
    assert config.CATCHUP_DAYS > 0

    assert config.now().tzinfo is not None
    assert config.today() == config.now().date()

    today = config.today()
    start, end = config.window_bounds(today)
    assert start.tzinfo is not None and end.tzinfo is not None
    assert start.strftime("%H:%M") == config.WINDOW_START
    assert end.strftime("%H:%M") == config.WINDOW_END
    span = (end - start).total_seconds()
    assert config.poll_max_attempts() > 0
    assert config.poll_max_attempts() * config.POLL_INTERVAL_SECONDS >= span
    assert config.window_bounds(today - timedelta(days=3)) is None

    assert config.in_window(today, datetime.combine(today, config.window_start_time()))
    assert config.in_window(today, datetime.combine(today, config.window_end_time()))
    assert not config.in_window(today, datetime.combine(today, config.window_start_time())
                                - timedelta(minutes=1))
    assert not config.in_window(today, datetime.combine(today, config.window_end_time())
                                + timedelta(minutes=1))
    assert not config.in_window(today + timedelta(days=1))
    assert config.in_window(today - timedelta(days=3))  # 历史补导不受限


def test_clock_and_window_are_timezone_aware():
    assert config.APP_TIMEZONE
    assert config.now().tzinfo is not None
    assert config.today() == config.now().date()
    bounds = config.window_bounds(config.today())
    assert bounds is not None
    assert all(b.tzinfo is not None for b in bounds)
    assert bounds[0].utcoffset() == config.now().utcoffset()


def test_wall_timestamp_follows_frozen_clock(monkeypatch):
    """本地 mtime 阈值与业务日期同源于 config.now()，可单点冻结。"""
    frozen = datetime(2026, 12, 30, 9, 0, 0, tzinfo=config.APP_TZ)
    monkeypatch.setattr(config, "now", lambda: frozen)
    assert config.wall_timestamp() == frozen.timestamp()
    assert abs(config.wall_timestamp() - datetime(2026, 12, 30, 1, 0, 0,
                                                 tzinfo=config.APP_TZ).timestamp()
               - 8 * 3600) < 1


def test_poll_max_attempts_follows_window_and_interval(monkeypatch):
    monkeypatch.setattr(config, "POLL_MAX_ATTEMPTS", 0)
    monkeypatch.setattr(config, "POLL_INTERVAL_SECONDS", 30)
    start = datetime.combine(date.min, config.window_start_time())
    end = datetime.combine(date.min, config.window_end_time())
    span = (end - start).total_seconds()
    a = config.poll_max_attempts()
    assert a * 30 >= span

    monkeypatch.setattr(config, "POLL_INTERVAL_SECONDS", 10)
    b = config.poll_max_attempts()
    assert b > a and b * 10 >= span

    monkeypatch.setattr(config, "POLL_MAX_ATTEMPTS", 7)
    assert config.poll_max_attempts() == 7


def test_selfcheck_survives_interval_change(monkeypatch):
    monkeypatch.setattr(config, "POLL_INTERVAL_SECONDS", 10)
    monkeypatch.setattr(config, "POLL_MAX_ATTEMPTS", 0)
    today = config.today()
    start, end = config.window_bounds(today)
    assert config.poll_max_attempts() * config.POLL_INTERVAL_SECONDS >= (end - start).total_seconds()


def test_offset_moves_whole_chain(monkeypatch):
    frozen = datetime(2026, 12, 30, 9, 0, 0, tzinfo=config.APP_TZ)
    monkeypatch.setattr(config, "now", lambda: frozen)
    monkeypatch.setattr(config, "IMPORT_DATE_OFFSET_DAYS", -1)

    target = date(2026, 12, 29)
    assert config.business_target_date() == target
    assert config.window_bounds(target) is not None
    start, end = config.window_bounds(target)
    assert start.date() == frozen.date() and end.date() == frozen.date()
    assert config.window_bounds(date(2026, 12, 28)) is None
    assert config.in_window(target)
    assert config.in_window(date(2026, 12, 28))  # 历史补导不受限
    assert not config.in_window(frozen.date())  # 未来日期不在窗口


def test_business_target_date_follows_offset():
    """目标日期由 business_target_date() 单点给出，随偏移平移。"""
    assert config.business_target_date() == config.today() + timedelta(
        days=config.IMPORT_DATE_OFFSET_DAYS)


def test_file_name_matches_exact_pattern():
    assert config.remote_file_name(date(2026, 12, 29)) == "F0929720261229000000.csv"
    assert config.call_date_from_name("F0929720261229.CHK") is None


def test_probe_target_now_covers_after_window(monkeypatch):
    """窗口前后判定与 in_window 分离：窗口结束后仍允许低频探测。"""
    day = date(2026, 12, 31)
    start, end = config.window_bounds(day)
    before = start - timedelta(minutes=1)
    after = end + timedelta(minutes=30)
    assert config.probe_target_now(day, before) is False
    assert config.probe_target_now(day, start) is True
    assert config.probe_target_now(day, end) is True
    assert config.probe_target_now(day, after) is True
    assert config.in_window(day, after) is False  # in_window 只管高频探测
    assert config.probe_target_now(day - timedelta(days=3)) is True  # 历史补导不受限


def test_validate_accepts_defaults():
    lines = config.validate()
    assert any("时区=" in line for line in lines)
    assert any("BASE_DIR=" in line for line in lines)


def test_validate_rejects_zero_min_import_rows(monkeypatch):
    monkeypatch.setattr(config, "MIN_IMPORT_ROWS", 0)
    with pytest.raises(config.ConfigurationError, match="MIN_IMPORT_ROWS"):
        config.validate()


def test_validate_rejects_bad_window(monkeypatch):
    monkeypatch.setattr(config, "WINDOW_START", "10:00")
    monkeypatch.setattr(config, "WINDOW_END", "08:35")
    with pytest.raises(config.ConfigurationError, match="WINDOW_START"):
        config.validate()


def test_validate_rejects_query_workers_over_pool(monkeypatch):
    monkeypatch.setattr(config, "QUERY_WORKERS", config.POOL_SIZE + 1)
    with pytest.raises(config.ConfigurationError, match="QUERY_WORKERS"):
        config.validate()


def test_validate_rejects_too_small_stale_threshold(monkeypatch):
    monkeypatch.setattr(config, "STALE_RUNNING_SECONDS", 1)
    with pytest.raises(config.ConfigurationError, match="STALE_RUNNING_SECONDS"):
        config.validate()


def test_validate_rejects_target_cap_below_waterline(monkeypatch):
    monkeypatch.setattr(config, "MAX_TARGETS_PER_ROUND", config.CATCHUP_DAYS)
    with pytest.raises(config.ConfigurationError, match="MAX_TARGETS_PER_ROUND"):
        config.validate()


def test_validate_rejects_read_timeout_over_query_timeout(monkeypatch):
    monkeypatch.setattr(config, "MYSQL_READ_TIMEOUT", config.QUERY_TIMEOUT_SECONDS + 1)
    with pytest.raises(config.ConfigurationError, match="MYSQL_READ_TIMEOUT"):
        config.validate_runtime()


def test_validate_rejects_connect_timeout_over_query_timeout(monkeypatch):
    monkeypatch.setattr(config, "MYSQL_CONNECT_TIMEOUT", config.QUERY_TIMEOUT_SECONDS + 1)
    with pytest.raises(config.ConfigurationError, match="MYSQL_CONNECT_TIMEOUT"):
        config.validate_runtime()


def test_validate_rejects_write_timeout_over_query_timeout(monkeypatch):
    monkeypatch.setattr(config, "MYSQL_WRITE_TIMEOUT", config.QUERY_TIMEOUT_SECONDS + 1)
    with pytest.raises(config.ConfigurationError, match="MYSQL_WRITE_TIMEOUT"):
        config.validate_runtime()


def test_validate_rejects_buffered_rows_over_cap(monkeypatch):
    monkeypatch.setattr(config, "MAX_BUFFERED_ROWS", config.BATCH_SIZE * config.SHARD_COUNT - 1)
    with pytest.raises(config.ConfigurationError, match="MAX_BUFFERED_ROWS"):
        config.validate()


def test_query_queue_size_follows_workers(monkeypatch):
    monkeypatch.setattr(config, "QUERY_QUEUE_SIZE", 0)
    assert config.query_queue_size() == max(
        config.QUERY_WORKERS * 4, config.MAX_PHONE_NUMBERS - config.QUERY_WORKERS, 1)
    # 默认推导必须覆盖单次合法请求上限，否则 pydantic 放行后必然撞 QueryBusy
    assert config.QUERY_WORKERS + config.query_queue_size() >= config.MAX_PHONE_NUMBERS
    monkeypatch.setattr(config, "QUERY_QUEUE_SIZE", 17)
    assert config.query_queue_size() == 17


def test_validate_runtime_rejects_inflight_capacity_below_request_limit(monkeypatch):
    """显式配小排队位时，启动期就拒绝「合法批量请求必然 503」的口径冲突。"""
    monkeypatch.setattr(config, "QUERY_QUEUE_SIZE", 1)
    with pytest.raises(config.ConfigurationError, match="MAX_PHONE_NUMBERS"):
        config.validate_runtime()


def test_validate_rejects_bad_lock_backend(monkeypatch):
    monkeypatch.setattr(config, "IMPORT_LOCK_BACKEND", "redis")
    with pytest.raises(config.ConfigurationError, match="IMPORT_LOCK_BACKEND"):
        config.validate()


def test_validate_rejects_zero_cooldown(monkeypatch):
    monkeypatch.setattr(config, "ATTEMPT_COOLDOWN_SECONDS", 0)
    with pytest.raises(config.ConfigurationError, match="ATTEMPT_COOLDOWN_SECONDS"):
        config.validate()


def test_validate_rejects_offset_outside_waterline(monkeypatch):
    monkeypatch.setattr(config, "IMPORT_DATE_OFFSET_DAYS", -config.CATCHUP_DAYS - 1)
    with pytest.raises(config.ConfigurationError, match="IMPORT_DATE_OFFSET_DAYS"):
        config.validate()


def test_serial_date_validation_is_cached():
    """日期前缀重复度极高，同一日期串应只解析一次。"""
    config._parse_serial_date.cache_clear()
    before = config._parse_serial_date.cache_info()
    for _ in range(10000):
        assert config.serial_date_of("20261228084183632081783") == "20261228"
    after = config._parse_serial_date.cache_info()
    assert before.misses == 0
    assert after.hits >= 9999
    assert after.misses == 1
    assert config.serial_date_of("20261341084183632081783") is None


# ------------------------------------------------------------------ 分层校验 / 单点判定
def test_validate_runtime_accepts_injected_deploy_env():
    lines = config.validate_runtime()
    assert any("时区=" in line for line in lines)
    assert any("部署连接参数已注入" in line for line in lines)


def test_validate_runtime_rejects_missing_deploy_keys(monkeypatch):
    monkeypatch.setattr(config, "ENV_INJECTED", set())
    with pytest.raises(config.ConfigurationError, match="未由 --env-file 注入"):
        config.validate_runtime()


def test_validate_runtime_rejects_query_workers_over_pool(monkeypatch):
    monkeypatch.setattr(config, "QUERY_WORKERS", config.POOL_SIZE + 1)
    with pytest.raises(config.ConfigurationError, match="QUERY_WORKERS"):
        config.validate_runtime()


def test_get_bool_accepts_common_spellings(monkeypatch):
    for value in ("1", "true", "TRUE", "yes", "on"):
        monkeypatch.setenv("SFTP_REUSE_SESSION", value)
        assert config._get_bool("SFTP_REUSE_SESSION", False) is True
    for value in ("0", "false", "FALSE", "no", "off"):
        monkeypatch.setenv("SFTP_REUSE_SESSION", value)
        assert config._get_bool("SFTP_REUSE_SESSION", True) is False
    monkeypatch.setenv("SFTP_REUSE_SESSION", "maybe")
    with pytest.raises(config.ConfigurationError, match="布尔值"):
        config._get_bool("SFTP_REUSE_SESSION", True)


def test_is_poll_target_is_single_source(monkeypatch):
    frozen = datetime(2026, 12, 30, 9, 0, 0, tzinfo=config.APP_TZ)
    monkeypatch.setattr(config, "now", lambda: frozen)
    monkeypatch.setattr(config, "IMPORT_DATE_OFFSET_DAYS", -1)
    assert config.is_poll_target(date(2026, 12, 29))
    assert not config.is_poll_target(date(2026, 12, 30))
    assert not config.is_poll_target(date(2026, 12, 28))
    assert config.window_bounds(date(2026, 12, 29)) is not None
    assert config.window_bounds(date(2026, 12, 28)) is None
