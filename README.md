# call_history

每日从 SFTP 拉取通话流水文件，按手机号分表落入 MySQL 8.0，并用 FastAPI 提供两个查询接口。

**部署方式只有一种：Docker**。`Dockerfile` 只提供运行时环境（Python + 精确锁定的依赖），
代码、`.env`、`data/` 全部由 `run.sh` 的 `-v <项目根>:/app` 挂卷提供，改代码无需重建镜像。
容器运行、模式与排障见 `how_to_run.txt`；本文只讲架构、数据契约与配置口径。

- 文件：`F09297{YYYYMMDD}000000.csv`（如 `F0929720261229000000.csv`），两列 `手机号 \t 通话流水号`，约 50MB / 150 万行每天；上游每天 **08:40 左右产出当天文件**，调度按此对齐
- 存储：流水号前 8 位自带日期，无需 `call_date` 列；按手机号取模分 100 张表；保留半年，超期自动清理
- 查询：`23456` 端口，`/api/callRecordEcho`、`/api/multiCallRecordsEcho`，流水号按流水号倒序（日期新→旧、同日由新到旧），单号最多返回 `QUERY_LIMIT` 条，单次查询最长等待 `QUERY_TIMEOUT_SECONDS` 秒（504）；在途容量满载立即返回 503（非阻塞拒绝，不卡事件循环）

## 快速开始（一键部署）

把部署方提供的两个镜像包（一个 mysql、一个本项目）放进 `docker_image/` —— 文件名含
`mysql` 的视为 MySQL 镜像，其余视为本项目镜像；也可用 `MYSQL_IMAGE_FILE` /
`APP_IMAGE_FILE` 显式指定路径。两个镜像包属外部依赖：由部署方提供，获取渠道与责任人由部署台账登记；
未 load 且 `IMAGE_DIR` 下无对应包时 `ensure_image()` 报错退出 1。

然后只需一条命令：

```bash
./run.sh
```

默认 `up` 模式自动完成镜像 load、MySQL 容器与库账号、按 `config.SHARD_COUNT`
建表，最后启动 `api` 与 `importer` 两个常驻容器；重复执行幂等（已 load、容器在跑、
表齐备都直接跳过）。完整步骤、端口/口令/分表数口径与排障统一见
`how_to_run.txt` 第 3 节，本处不复述。
`AUTO_BOOTSTRAP=0` 可跳过自动准备，沿用手工流程。
模式清单的唯一事实源是 `run.sh` 的 `MODES` 数组：`up` / `api` / `schedule` / `once` / `cleanup` / `check` / `exec` / `test` / `logs` / `stop` / `help`。
常驻容器由 `start_resident()` 以 `-d --restart <RESTART_POLICY>` 启动、不加 `--rm`；一次性/交互模式用 `--rm -i`、独立容器名并自动 `--no-healthcheck`。
`./run.sh stop` 只停 api 与 importer 两个常驻容器，MySQL 容器与 `mysql_data/` 保留。

接口验证：

```bash
curl -s -X POST http://127.0.0.1:23456/api/callRecordEcho \
 -H 'Content-Type: application/json' -d '{"phone_number":"15020868271"}'
# {"results":["20261229...","20261228..."]}

curl -s -X POST http://127.0.0.1:23456/api/multiCallRecordsEcho \
 -H 'Content-Type: application/json' -d '{"phone_numbers":["13734384951","13658622721"]}'
# {"results":{"13734384951":["...","..."],"13658622721":[]}}
```

验收信号：`./run.sh check` 打印「配置自检通过」且退出码 0；`./run.sh test` 为 `pytest -q` 全绿；
`curl -s http://127.0.0.1:23456/healthz` 返回 `{"status":"ok"}`，
`curl -s http://127.0.0.1:23456/readyz` 返回 `{"status":"ready"}`，
`curl -s http://127.0.0.1:23456/ops/status` 返回 `version` / `source_revision` / `cleanup` / `import`。

服务只注册 `/api/callRecordEcho` 与 `/api/multiCallRecordsEcho` 两个精确查询路径，
两个接口对号码长度使用同一 `Phone` 约束。

## 目录结构

应用代码放在项目根的包 `call_history/`，根目录同时放项目元文件与容器入口。

```
call_history/
├── Dockerfile               # 运行时镜像（只装依赖，不含任何项目代码）
├── Dockerfile.test          # 在运行时镜像上叠加 dev 依赖，仅供 ./run.sh test
├── constraints.txt          # 全量传递依赖锁（pip freeze）
├── run.sh                   # 容器部署唯一入口（up/api/schedule/once/cleanup/check/test...）
├── .dockerignore            # 白名单式：只放行 5 个构建所需文件（2 个 Dockerfile 与 3 个依赖清单），由一致性守卫校验
├── README.md                # 架构、数据契约、配置口径（本文）
├── how_to_run.txt           # 容器运行手册（模式、环境变量、排障）
├── pyproject.toml           # 项目根标记 + pytest 配置（不承载包元数据）
├── requirements.txt         # 运行时顶层依赖唯一真源（精确锁定 ==）
├── requirements-dev.txt     # 离线自检依赖（只进 Dockerfile.test）
├── .env / .env.example / .gitignore
├── call_history/            # 应用代码（唯一 Python 包）
│   ├── __init__.py          # 唯一版本真源 __version__；__main__.py 转发到 CLI
│   ├── config.py            # 唯一默认值真源 + 分表/文件名规则 + 时钟 + 分层 validate()
│   ├── deps.py              # 镜像依赖 ↔ 挂卷 requirements.txt 启动期契约校验
│   ├── db.py                # 连接池、建表、状态机、查询、清理、ops_log 运维状态
│   ├── sftp_import.py       # SFTP 探测/下载、流式解析、批量入库、归档、中断收尾
│   ├── maintenance.py       # 清理闭环唯一入口 + 独立清理线程循环
│   ├── file_lock.py         # 跨容器导入互斥（fcntl 非阻塞文件锁）
│   ├── logging_setup.py     # 统一日志配置
│   ├── cli.py               # 唯一任务入口（--check/--once/--daemon/--cleanup/--init-db）
│   └── api.py               # FastAPI 服务（python -m call_history.api）
├── docs/schema.md           # 数据模型与清理 SQL 口径（唯一 SQL 说明处）
├── tests/                   # 离线回归 + 部署一致性守卫（无需真实 SFTP / MySQL）
├── data/incoming|archive/   # 本地下载与归档目录（挂载卷内）
├── docker_image/            # 两个本地镜像包（mysql / 本项目），一键部署自动 load
└── mysql_data/              # 一键部署自动创建，挂到 MySQL 容器 /var/lib/mysql
```

`docker_image/` 与 `mysql_data/` 均由 `.gitignore` 忽略，不进版本库，也不进构建上下文。

配置源为 `call_history/config.py`（唯一默认值真源）与**容器环境变量**：
`.env` 是项目内文件，随代码一同提供；`run.sh` 用 `--env-file <项目根>/.env` 注入，
`config.py` 只调 `os.getenv`，不读 `.env` 文件。
`.env.example` 只是可调项清单，全为注释、不重复默认值。
**不要把整套默认值抄进 `.env`**，否则更高优先级的 env 会盖住 `config.py`，以后改默认参数不生效。

`config.now()` / `today()` / `now_naive()` / `wall_timestamp()` 是全项目唯一业务时钟入口
（时区由 `APP_TIMEZONE` 指定），窗口、文件名日期、补导水位、`import_log` 时间戳与本地
mtime 阈值全部基于它；时间戳由 Python 侧注入，不调用 SQL 侧时间函数。
`maintenance.py` 的 `time.monotonic()` 仅用于耗时计时，不参与日期判断。

**校验分层**：`validate_runtime()` 检查部署连接参数是否确实由 `--env-file` 注入（缺失即报错，
不静默回落内置默认值）以及 `POOL_SIZE` / `QUERY_WORKERS` / `QUERY_TIMEOUT_SECONDS` /
三个 `MYSQL_*_TIMEOUT`（均须 ≤ 查询超时）/ `QUERY_QUEUE_SIZE` 等通用约束，**API 与 CLI 都调用**；
`validate()` 在其上追加窗口先后、补导水位容量（`MAX_TARGETS_PER_ROUND >= CATCHUP_DAYS+1`）、
缓冲峰值上限（`BATCH_SIZE × SHARD_COUNT <= MAX_BUFFERED_ROWS`）、僵死阈值等导入侧约束，
**仅 CLI 调用**。两者之后还有 `deps.verify()`：比对挂卷 `requirements.txt`
与镜像内已安装版本、确认顶层依赖在 `constraints.txt` 中锁定同一版本，并逐一校验镜像内
已安装的传递依赖版本，不一致即退出码 2。
`./run.sh check` 即 `python3 -m call_history.cli --check`，离线打印配置摘要并完成依赖契约校验。

**目标文件日期**由 `business_target_date() = today() + IMPORT_DATE_OFFSET_DAYS` 统一给出；
`config.is_poll_target()` 是「是否允许窗口轮询」的单点判定，
`wait_for_remote_ready()` 的入口是它在探测链路上的唯一消费点（**在导入锁外**），
`window_bounds()` / `in_window()` / `probe_target_now()` 复用它做时段判定。
CLI / importer 只传一个 `poll` 意图，不重复判定；就绪签名交给
`download_daily_file(sig=...)` 在锁内单次下载。
**建表入口只有** `python3 -m call_history.cli --init-db`（手工是
`./run.sh exec ...`；一键部署由 `ensure_schema()` 在表不齐时用同一镜像执行），
DDL 单一真源是 `db.py` 的 `SHARD_DDL` / `IMPORT_LOG_DDL` / `OPS_LOG_DDL`。

## 容器进程结构

| 容器 | 命令 | 生命周期 |
|---|---|---|
| `call_history-mysql` | `mysql:8.0`（一键编排自动 load 并创建） | 常驻，`-p 23608:3306`，`-v mysql_data:/var/lib/mysql`，root 口令 `liushui666`，`--security-opt seccomp=unconfined` |
| `call_history-api` | `python3 -m call_history.api` | 常驻，`-p 23456:23456`，镜像 HEALTHCHECK 生效 |
| `call_history-importer` | `python3 -m call_history.cli --daemon` | 常驻，`--no-healthcheck`；导入主循环 + **独立清理线程** |
| 一次性清理容器 | `./run.sh cleanup` | 仅手工强制重跑当日清理，与清理线程共用抢占槽 |
| 一次性补导容器 | `./run.sh once 20261229` | 手工触发 |

`./run.sh`（默认 `up`）先经一键编排起 MySQL 容器，再**逐容器**判断状态拉起应用常驻容器：
已 running 的跳过、其余各自 `start_resident`，因此单个容器挂掉后重复执行 `up` 能只补起它，
不会因另一个容器仍在跑而 `exit 1`。时区与 `.env` 引号的一致性校验只对「真正要起容器」的模式生效，
`logs` / `stop` 属纯运维动作，不受运维 shell 本地 `TZ` 影响。
daemon 内两条独立执行线：

- **导入主循环（低频守护）**：每轮重算补导水位、目标日优先，按 `probe_target_now()`
  单点时段判定挑目标，然后统一按 `IDLE_POLL_INTERVAL_SECONDS` 低频等待。
  窗口内的高频轮询由导入链路内层 `wait_for_remote_ready()` 按 `POLL_INTERVAL_SECONDS`
  驱动（最多 `poll_max_attempts()` 次），外层不再维护 15s/300s 双计时器；历史日期
  由内层降为单次探测，天然按低频轮次节流，不会被每 15 秒重复探测；
- **清理线程**（`maintenance.run_cleanup_loop`）：低频唤醒尝试 `maybe_cleanup()`，与导入长轮询互不阻塞，
  共享同一个停止事件，SIGTERM 后立即退出。「每日一次」仍由 `ops_log` 的 CAS 保证；
  该线程每低频轮次还独立复位僵死 `running`，结果单独写入 `ops_log` 供 `/ops/status` 观测，
  不受当日清理槽限制。

**容器网络**：容器内 `127.0.0.1` 指向自己，因此 `.env` 的 `MYSQL_HOST` 用
`host.docker.internal`，由 `run.sh` 的 `--add-host=host.docker.internal:host-gateway`
映射到宿主机网关；`ADD_HOST_OPT=0` 可关闭该参数（如改用 host 网络）。

**跨容器互斥**：常驻 importer 与一次性补导容器同宿主机内核、共享同一份 bind mount，
`file_lock.py` 的 fcntl 锁跨容器有效，只包住「状态 CAS → 下载 → 入库 → 归档 → 标记」；
`mark_start` 的 CAS（已 done 则整行不动）与 `mark_failed`/`mark_done` 的状态约束再兜一层。
**就绪轮询（`wait_for_remote_ready`）在锁外**：不持锁、不写 `import_log`，正常等待直接返回
未就绪、日期仍留在补导水位；真异常由 `_record_probe_failure` 补记 `failed` 并累加 attempts，
保住 `/ops/status` 的告警出口。锁内只按锁外观察到的 `(size, mtime)` 签名单次下载，
文件在拿锁期间被替换会由下载字节数校验发现并按真失败重试，不会依据过期签名继续等。
这样 85 分钟生成窗口不再长期占锁，手工补导不会一直拿到 75。
拿不到锁抛 `ImportLockContended`，CLI 以退出码 **75** 结束，编排层可区分「另一容器在跑」与「文件没到」（退出码 1）。
窗口起点前 `probe_target_now()` 把目标日从本轮目标中剔除（水位非空时仍只补历史缺口），
`wait_for_remote_ready` 也据此直接返回未就绪而不 sleep 等窗口；两处共用同一时段判定。

**优雅停止**：`cli.main()` 注册 SIGTERM/SIGINT handler，置停止事件并调用
`sftp_import.request_shutdown()`；下载与入库两段都用可中断等待，命中 `ImportInterrupted`
时统一落 `mark_not_ready`（不累加 attempts、留在补导水位）；锁外等待被中断则直接返回未就绪、
不写 DB 状态。`finally` 释放复用的 SSH/SFTP 长连接并 join 清理线程。仅真异常落 `mark_failed`。
`run.sh stop` 先 `docker stop -t 180` 再归档日志、删容器。

## 清理闭环与可观测

`RETENTION_DAYS=183`（约半年）。`maintenance.maybe_cleanup()` 是清理唯一入口，
由独立清理线程低频调用；手工 `--cleanup` 以 `force=True` 走同一入口。

- `db.claim_cleanup_slot()` 用 `ops_log` 单行做跨进程 CAS：同一业务日只有一个执行者，
  上次清理卡在 `running` 超过 `STALE_RUNNING_SECONDS` 后允许重新抢占。force 也尊重 running 保护。
- 一次清理依次执行 `db.purge_expired()`（100 张表分批 DELETE）、`cleanup_local_files()`
  （归档与 `.part` 残留），结果（耗时、删除行数、错误、清理水位）写回 `ops_log`；
  僵死 `running` 复位由清理线程每低频轮次独立执行，不挂在本槽位上。
- **清理水位两用**：`ops_log.last_cleanup_cutoff` 记录上次成功清理到的过期水位。
  - 已覆盖本次 cutoff：`purge_expired` 跳过 100 张表的空扫描；
  - 落后于本次 cutoff：作为范围 DELETE 的下界，只扫「上次水位日 → 本次 cutoff」新增区间。
    下界用 8 位日期串 `serial_date_str()` 切分，保证水位日当天整组行都进入扫描；
    不能用 `serial_cutoff()` 的补零阈值（会把该日后缀较短的流水号永久排除）。
  `import_log` 老记录删除两种情形都执行（不受跳过影响）；失败不推进水位
  （COALESCE 保留现有水位），不会误跳后续真清理。
- `GET /ops/status` 返回 `version`、`source_revision`（由 `run.sh` 注入）、`app_timezone`、
  `cleanup` 状态与 **`import` 状态**（`states` 状态分布、`max_import_attempts`、
  `min_import_rows`、`exhausted` 触顶被判废的日期、`recent_failures` 真失败明细、
  `suspicious` 已标 done 但有效行数低于下限的存量日期）。导入侧状态可观测。
- `GET /healthz` 是**进程级存活探针**，不探 DB（镜像 HEALTHCHECK 用它，DB 抖动不标 unhealthy）；
  `GET /readyz` 是 DB 级就绪探针，供编排排障显式调用。

清理 SQL 的双条件口径与 `import_log` / `ops_log` 字段说明统一见 `docs/schema.md`，此处不重复 DDL/SQL。

## 调度：对齐上游生成时刻 + 漏导自愈

上游文件在当天上午 08:40 左右一次性产出，文件名里的日期就是当天。

- `IMPORT_DATE_OFFSET_DAYS=0`，拉当天文件；改为 `-1` 时目标文件日期、窗口判定、水位上界、
  当天优先级与轮询判定会一起平移，生成窗口仍落在**生成日**的 08:35~10:00。
- 调度对齐到 `WINDOW_START=08:35` ~ `WINDOW_END=10:00`：当天目标窗口内每 15s 探测一次；
  探测次数由 `poll_max_attempts()` 按窗口长度与间隔自动推导。
- **三个时段由 `config.probe_target_now()` 单点判定**（daemon 与 `wait_for_remote_ready` 共用）：
  - 窗口起点之前：把目标日从本轮剔除，只补历史缺口；连缺口也没有就低频等待
    （`IDLE_POLL_INTERVAL_SECONDS`），不建 SFTP 连接、不持导入锁；
  - 窗口内：锁外高频轮询由 `wait_for_remote_ready()` 按 `POLL_INTERVAL_SECONDS`
    驱动，daemon 外层只按 `IDLE_POLL_INTERVAL_SECONDS` 低频守护，不叠加第二套计时器；
  - **窗口已过：仍按低频调用 `import_file`**，`wait_for_remote_ready` 会把目标日降级为
    单次立即探测（文件早已写完，无需再等两轮稳定判据）。上游 10:30 才产出也能当天入库，
    不必等次日该日期变成历史缺口才补导。
- **目标日优先 + 补导水位**：`build_targets()` 每轮从 `import_log` 重算以
  `business_target_date()` 为上界、`CATCHUP_DAYS`（默认 7）内仍需尝试的日期；
  目标日排第一，历史部分保留 `pending_dates` 的优先级顺序（从未尝试 > 最久未尝试），
  不做二次日期排序，避免长期 `not_ready` 占满 `MAX_TARGETS_PER_ROUND` 名额饿死后续日期。
  该上限须 `>= CATCHUP_DAYS + 1`，由 `validate()` 启动期强校验。历史日期由内层降为
  单次立即探测，随 daemon 的低频轮次（`IDLE_POLL_INTERVAL_SECONDS`）节流，不跟着
  目标日的 15s 内层轮询一起空转。

**等待与失败分离（重点）**：

| 情形 | 落地状态 | attempts |
|---|---|---|
| 锁外等待：上游未产出 / 未到稳定判据 / 轮询耗尽（`RemoteFileNotReady`） | 不写 DB，日期留在水位 | 不变 |
| 锁内下载：`RemoteFileNotReady`（签名过期） | `not_ready`，留在水位 | 不变 |
| `docker stop` / 滚动重启（`ImportInterrupted`，锁内下载与入库两段一致；锁外等待直接返回） | `not_ready` / 不写 DB，留在水位 | 不变 |
| 有效行数 < `MIN_IMPORT_ROWS`（占位文件或上游格式漂移） | `failed`，禁止标 `done` | `+1` |
| SFTP 断连、认证/权限失败、下载重试耗尽、解析/入库/归档异常 | `failed`，`mark_failed` 上抛 | `+1` |

`remote_stat()` 只把 `ENOENT` 当作「文件尚未出现」，其余异常丢弃缓存、重建会话一次后上抛；
`wait_for_remote_ready` 不把这类异常吞成 warning 继续轮询，而是原样上抛给
`import_file`，由 `_record_probe_failure` 落 `mark_failed`。这样「SFTP 口令失效」不会被
伪装成「上游还没产文件」，连续多日静默漏导且零告警。
`attempts` 达到 `MAX_IMPORT_ATTEMPTS`（默认 5）即暂退水位并打 warning，
同时出现在 `/ops/status` 的 `import.exhausted` 里；**`mark_done` 成功后清零**。
触顶记录的 `finished_at` 超过 `ATTEMPT_COOLDOWN_SECONDS`（默认 3600s）后自动重新
纳入水位，每次重试失败都会刷新 `finished_at`，形成「每冷却一轮重试一次」的退避，
故障恢复后无需人工逐日补导。手工 `--once --date` 不走水位，可强制重试。

**防拉到占位/半成品**：每次探测取远端 `stat` 的 `(size, mtime)`，要求
`size >= MIN_FILE_SIZE_BYTES`（默认 1 MB）且连续 `STABLE_CHECKS=2` 次签名不变才下载。
下载写 `.part` 再 `os.replace` 原子改名，并校验下载字节数与远端一致，失败重试 3 次；
每次重试前重新观察远端签名（上游重传/替换后不用旧字节数反复失败），签名失效按
正常等待落 `not_ready`；异常时删除 `.part`。**CHK 文件**（`F09297{YYYYMMDD}.CHK`）不读取、不参与就绪判断、不做任何处理；
代码只按精确文件名 `F09297{YYYYMMDD}000000.csv` 拉取。目录里曾有 34 字节的占位 CSV，
正常文件是 57~69 MB，只看「文件存在」会把占位文件当当天数据导入。
**入库后再补一道行数下限**：`MIN_IMPORT_ROWS`（默认 1000 行，远低于 150 万行/日的量级）
在 `import_file` 状态机里判定，有效行数不足抛 `ImportDataSuspicious` → `failed`，
不归档、不标 `done`。文件大小与稳定判据挡不住「格式漂移但体积够大」的文件，
行数口径才能防止 0 行 / 全脏数据被判成功后从补导水位永久消失；历史上已错标的
低行数 `done` 会出现在 `/ops/status` 的 `import.suspicious` 里。

## 数据模型与分表

`call_record_00` ~ `call_record_99`，`shard = int(phone_number) % 100`（非数字回退 crc32）。
字段：`id BIGINT UNSIGNED AI`、`phone_number VARCHAR(20)`、`call_serial VARCHAR(64)`
（前 8 位固定 YYYYMMDD，按字符串存避免精度/前导零问题）。完整说明见 `docs/schema.md`。

**不设 `call_date` 列**：日期是流水号自身的固有属性。

### 排序口径

查询 `ORDER BY call_serial DESC`，一维倒序即可：前 8 位日期定长且位置固定，
日期新的整组排在前面；同一天内流水号大的在前。唯一键 `uk_phone_serial` 正好是覆盖索引，
反向扫描不回表、不 filesort。排序依据是**流水号自带日期**，与文件日期无关。
流水号并非定长（样本为 23/24/25 位），因此同日内字符串倒序不严格等于数值序；
本项目口径是同日按流水号倒序，若上游要求严格数值序需把同日部分单独归一化。

规模估算：150 万行/日 × 183 天 ≈ 2.7 亿行，100 张表每表约 270 万行；
查询按号码定点命中单表，多号码接口在显式 `ThreadPoolExecutor(QUERY_WORKERS)` 内并发
（worker 数与连接池容量对齐）。在途任务容量 = worker 数 + `query_queue_size()` 个排队位，
由非阻塞信号量抢占：满载抛 `QueryBusy`（503），不会像有界 `queue.Queue` 那样把
`run_in_executor` 的阻塞 put 卡在事件循环上、拖死 `wait_for` 超时与健康探针；
`Future` 完成或取消即释放名额。不会跨表 JOIN。

单次批量请求最多 `MAX_PHONE_NUMBERS`（默认 100）个号码；`query_queue_size()` 默认推导
保证在途容量（`QUERY_WORKERS + 排队位`）不小于该上限，且由 `validate_runtime()`
启动期强校验，避免 pydantic 放行后必然撞 `QueryBusy`（503）。过载拒绝与单点查询失败
时都会显式取消已提交的 Future，不把丢弃的任务留在后台占线程与连接。

**幂等**：`import_log` 记录每个文件的状态、有效解析行数、错误与 `attempts`；
`done` 直接跳过，唯一键 + `INSERT IGNORE` 保证中途失败重跑不产生重复数据。
**脏行显式丢弃**：导入前校验号码/流水号长度、流水号前 8 位日期
（按日期串缓存解析，150 万行约 0.35s），并拒绝含 U+FFFD 的字段。

## 导入链路

```
--daemon 容器（导入主循环：重算补导水位，目标日优先 + 历史按水位优先级）
  → probe_target_now 单点时段判定（窗口前剔除目标日只补历史 / 窗口内高频 / 窗口后低频单次）
  → wait_for_remote_ready（**导入锁外**）：经 config.is_poll_target() 单点判定是否窗口轮询
  → 跨容器文件锁 → import_log 状态 CAS（running）
  → download_daily_file(sig=...)（**锁内单次**，不轮询）
  → SFTP getfo 到 data/incoming/*.csv.part → os.replace
  → 逐行 split('\t')（列数不足回退 split()）+ 长度/日期校验 → 按分片独立缓冲 5000 行
  → executemany INSERT IGNORE + commit → 有效行数 >= MIN_IMPORT_ROWS（否则 failed）
  → 文件移入 data/archive → import_log=done（attempts 清零）
```

使用 `paramiko` 做 SFTP，**复用 SSH/SFTP 长连接**，取用前检查 transport 活性，失效即重建。
`DBUtils.PooledDB + PyMySQL` 做连接池（懒加载加锁）；读写全程流式/分批，
不会把 150 万行整体读进内存，但按分片独立缓冲的峰值驻留是
`BATCH_SIZE × SHARD_COUNT`（默认 50 万行元组），启动期由 `MAX_BUFFERED_ROWS`
（默认 100 万）强校验，调大这两个参数要一起评估内存。
先归档再标 `done`。API 侧 `await db.query_serials()`，DB 侧用显式执行器 + 非阻塞名额单层限流；
PyMySQL 连接/读/写超时保证 `wait_for` 取消后遗留的线程能自行释放连接池。

## 配置与运维要点

- 配置项及默认值以 `call_history/config.py` 为唯一真源，可用同名环境变量覆盖；
  `.env` 只列部署覆盖项，**不要复制整套默认值**，且**值一律不加成对引号**：
  `docker --env-file` 不剥离引号，`run.sh` 的 `reject_quoted_env_values()` 会在起容器前
  明确报错，避免部署脚本读到的端口/口令与容器内实际环境变量静默错位。
- 运行环境基线：`Dockerfile` 基于 `docker.1ms.run/library/python:3.12-slim`，镜像 `ENV`
  固定 `PYTHONPATH=/app`、`TZ=Asia/Shanghai`、`APP_TIMEZONE=Asia/Shanghai`；运行时顶层依赖由
  `requirements.txt` 以 `==` 精确锁定，全量传递依赖由 `constraints.txt` 锁定，安装时以
  `-c /tmp/constraints.txt` 约束；dev 依赖只在 `Dockerfile.test` 叠加。
- 部署必需连接参数（SFTP/MYSQL 主机、账号、目录）必须由 `--env-file` 注入，
  缺失时 `validate_runtime()` 启动期报错；`MYSQL_HOST` 写 `host.docker.internal`。
- 一键编排把 MySQL 固定为 `MYSQL_HOST_PORT=23608`、root 口令 `liushui666`，
  并**校验** `.env` 的 `MYSQL_PORT` 与之相等，不一致即报错退出（`run.sh` 不写回配置文件）；
  应用账号口令仍取 `.env` 的 `MYSQL_PASSWORD`。
  `MYSQL_DATA_DIR`（默认 `<项目根>/mysql_data`）是持久化数据卷，容器不重建、
  不随 `--rm` 删除，别手工清空；`IMAGE_DIR` 默认 `<项目根>/docker_image`。
  `./run.sh stop` 只停 api 与 importer，MySQL 容器与数据卷保留。
  全局 `--seccomp`（`SECCOMP_OPT`）对 MySQL 容器与所有应用容器一致生效，默认
  `unconfined`；已存在的 MySQL 容器不会被重建，仅在其 `SecurityOpt` 不含期望值时
  打印告警，要对齐需先 `docker rm call_history-mysql`（数据在 `mysql_data/` 不丢）。
  分表数由启动期从挂卷代码的 `config.SHARD_COUNT` 单点解析，无需同步第二份常量。
- 镜像 tag 与挂卷代码无绑定关系；启动期 `deps.verify()` 比对顶层依赖版本与
  `constraints.txt` 锁定记录，`source_revision` 由 `run.sh` 注入供 `/ops/status` 展示。
- `SHARD_COUNT` 一旦写入数据就不要只改数字重启，否则分表路由会错位。
- 若上游生成时刻变化，改 `WINDOW_START` / `WINDOW_END` 即可；窗口只对目标日生效，
  窗口后仍有低频单次探测兜底。
- 若某天确实无通话数据、上游只产出极小 CSV，会持续留在补导水位（锁外等待不写 DB 状态）；
  确认无数据后可临时调低 `MIN_FILE_SIZE_BYTES` 并用 `--date` 强制补导。
- 导入成功口径：`MIN_IMPORT_ROWS`（默认 1000 行有效行）由 `config.py` 单点给出并受
  `validate()` 校验（须 > 0），低于下限落 `failed`，用 `--once --date` 确认无数据后可临时调低。
- 查询有 `QUERY_LIMIT`（默认 1000 条/号）、`QUERY_WORKERS`（默认 8，不超过连接池容量）、
  `QUERY_TIMEOUT_SECONDS`（默认 15s，超时 504）、`QUERY_QUEUE_SIZE`（在途排队位上限，
  与 worker 数共同构成在途容量，满载 503）与 `MYSQL_CONNECT/READ/WRITE_TIMEOUT`
  （均 ≤ 查询超时，连接级兜底保证线程能释放）。
- `API_PORT`（config 默认值）与 `PORT_MAP` 的容器侧端口由 `run.sh` 的 `sync_api_port()`
  启动期校验，镜像 `EXPOSE` / HEALTHCHECK 端口由部署一致性守卫比对；`PORT_MAP` 宿主侧可自由映射。
- 自检：`./run.sh test`（用 `TEST_IMAGE`，镜像内已含 dev 依赖）或 `pytest -q`；
  `pyproject.toml` 固定 `pythonpath = ["."]`，`tests/` 已包化，任意 cwd 下都可运行。
  `tests/test_run_sh_behavior.py` 用 fake docker 覆盖 `up` 逐容器幂等、`stop`/`logs` 不被
  本地时区拦截、引号值被拒等编排边界，不需要真实 Docker / MySQL / SFTP。
- **部署边界**：`IMPORT_LOCK_BACKEND=fcntl`（默认）与 `host.docker.internal` 要求同宿主机
  内核 + 共享 bind mount；若把 `LOCAL_INCOMING_DIR` 移出共享挂卷，fcntl 互斥失效，只剩
  `import_log` CAS 兜底。多主机 / K8s 多副本场景设 `IMPORT_LOCK_BACKEND=mysql` 改用
  MySQL 会话级 `GET_LOCK`（临界区持同一连接，退出 `RELEASE_LOCK`），并显式配置 MySQL 地址。
- 半年清理当前用「日期前缀水位下界 + 双条件范围 DELETE + 分批提交」，不会重复扫已清理区间。
  若后续单表仍偏大需要 `DROP PARTITION`，注意现有唯一键不含生成列 `serial_date`，
  不能直接按它分区；可行路径与迁移约束的评估结论见 `docs/schema.md`，属需独立验证的结构变更。
- 属外部依赖：SFTP 连接信息、MySQL 账号与上游每日 CSV 由上游/运维提供，
  注入渠道为项目根 `.env`（`run.sh --env-file`），责任人由部署方在运维台账登记。
