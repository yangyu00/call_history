# 数据模型说明

纯参考文档，**不承载建表 DDL**。容器部署与运行入口见 `how_to_run.txt`；本文件不随镜像进入容器。

唯一建表入口：

```
./run.sh exec python3 -m call_history.cli --init-db
```

该命令调用 `call_history.db.init_schema()`，按 `config.SHARD_COUNT` 与
`config.TABLE_PREFIX` 生成分表、`import_log` 与 `ops_log`；DDL 的单一真源是
`call_history/db.py` 中的 `SHARD_DDL` / `IMPORT_LOG_DDL` / `OPS_LOG_DDL`，
分片表的 `VARCHAR` 长度由 `config.PHONE_MAX_LEN` / `SERIAL_MAX_LEN` 格式化注入，
与导入前 `_valid_row()` 的校验常量同源。

库与账号由 `run.sh` 一键部署的 `ensure_database_and_user()` 幂等创建
（`CREATE ... IF NOT EXISTS` + `GRANT`）；手工部署时由运维按下例创建，不属于本文件执行内容：

```sql
CREATE DATABASE IF NOT EXISTS call_history DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
CREATE USER IF NOT EXISTS 'call_history'@'%' IDENTIFIED BY '...';
GRANT ALL PRIVILEGES ON call_history.* TO 'call_history'@'%';
```

## 分片表 `call_record_00 ... call_record_99`

| 字段 | 类型 | 说明 |
|---|---|---|
| id | BIGINT UNSIGNED AUTO_INCREMENT | 主键 |
| phone_number | VARCHAR(20) | 手机号 |
| call_serial | VARCHAR(64) | 前 8 位固定 YYYYMMDD |

- `UNIQUE KEY uk_phone_serial (phone_number, call_serial)`：去重 + 查询覆盖索引
- `KEY idx_serial (call_serial)`：清理时范围扫描 / ORDER BY
- 路由：`shard = int(phone_number) % SHARD_COUNT`（非数字回退 crc32）
- 不设 `call_date` 列：日期是流水号的固有属性。

## `import_log`（导入幂等与补导水位）

`file_name VARCHAR(128) PK`、`call_date DATE`（文件日期）、
`status running/done/failed/not_ready`、`row_count BIGINT`（有效解析行数）、`error TEXT`、
`attempts INT UNSIGNED`、`started_at`、`finished_at`；
索引 `idx_call_date(call_date)`、`idx_status_started(status, started_at)`。

- `not_ready`：上游未产出 / 未到窗口，由 `mark_not_ready()` 写入，**不递增 attempts**，
  日期始终留在补导水位（正常等待不算失败）。
- `attempts` 是**连续真失败次数**：由 `mark_failed` / `reset_stale_running` 递增，
  `mark_done` 成功后清零。达到 `MAX_IMPORT_ATTEMPTS` 的日期暂退补导水位，
  避免死缺口阻塞当天导入。
- `row_count` 是有效解析行数（含唯一键去重被忽略的行）。低于
  `config.MIN_IMPORT_ROWS` 时 `import_file` 抛 `ImportDataSuspicious` 落 `failed`，
  不归档、不标 `done`；`db.import_status()` 同时把「已 done 但 row_count 低于下限」的
  存量日期列进 `suspicious`，经 `/ops/status` 暴露。

## `ops_log`（清理闭环状态，单行 id=1）

`last_cleanup_date`、`last_cleanup_cutoff`（上次成功清理到的过期水位）、
`cleanup_started_at`、`last_cleanup_at`、
`last_cleanup_deleted`、`last_cleanup_removed`、`last_cleanup_stale`（最近一轮清理线程
复位的僵死 `running` 条数）、`last_cleanup_seconds`、
`last_cleanup_error`（NULL=成功 / `running`=进行中 / 其余为错误）。

`claim_cleanup_slot()` 用它做跨进程 CAS 抢占，保证 daemon 与手工 `--cleanup`
同一业务日只有一个执行；`record_cleanup_result()` 写回耗时与删除行数，
经 `GET /ops/status` 的 `cleanup` 字段暴露。

`import_log` 的状态分布与真失败明细由 `db.import_status()` 聚合，经 `GET /ops/status`
的 `import` 字段暴露（`states` / `max_import_attempts` / `exhausted` / `recent_failures`），
用于发现连接异常连续失败、attempts 触顶被判废等静默漏导。

## 半年清理口径

由独立清理线程经 `maintenance.maybe_cleanup()` 触发 `db.purge_expired()`，双条件：

```sql
WHERE [call_serial >= config.serial_date_str(skip_cutoff) AND]  -- 水位推进时的下界（8 位日期串）
      call_serial < config.serial_cutoff(cutoff)      -- 走 idx_serial 范围扫描
  AND LEFT(call_serial,8) < cutoff日期串              -- 语义兜底
ORDER BY call_serial LIMIT DELETE_BATCH_SIZE
```

下界只能用 `serial_date_str()` 的 8 位日期串，不能用 `serial_cutoff()` 的
「日期 + 补零」阈值：上次清理删的是 `LEFT(call_serial,8) < 上次水位日`，留下的正是
水位日当天整组行，水位推进后这一组必须整体进入本次扫描区间；补零阈值会把该日
后缀字典序较短的流水号排除，且水位只增不减，这些行将永久滞留。

每批 commit 一次；`import_log` 老记录删除**始终执行**（不受水位跳过影响），
另由清理线程每低频轮次复位超过 `STALE_RUNNING_SECONDS` 的僵死 `running`、
清理本地过期归档与 `.part` 残留。

`purge_expired(skip_cutoff=...)` 比对 `ops_log.last_cleanup_cutoff`：
- 已覆盖本次 cutoff：没有新的过期边界，跳过 100 张表的空扫描；
- 落后于本次 cutoff：作为范围下界，只扫「上次水位日 → 本次 cutoff」新增区间，
  不重复扫已清理区间。
成功才写回新水位，失败时 `COALESCE` 保留现有水位，不误跳后续真清理。

僵死 `running` 复位由清理线程每低频轮次独立执行，结果经
`record_stale_reset()` 单独写入 `last_cleanup_stale`；`record_cleanup_result()`
只写清理结果与水位，不覆盖该计数。

**分区方案评估**：MySQL 要求每个唯一键包含分区列，现有
`uk_phone_serial(phone_number, call_serial)` 不含生成列 `serial_date`，
故不能直接按 `serial_date` 做 RANGE 分区；可行路径是
`PARTITION BY RANGE COLUMNS(call_serial)`（分区列已在唯一键内）或先改唯一键，
属于需独立迁移验证的结构变更，当前方案不实施。
