"""部署一致性守卫：只校验「容器运行必需的结构」与「口径唯一真源」。

不锁源码片段/函数命名这类实现快照；时段判定、优雅停止、锁与水位等组合
行为回归由同目录 test_cli.py / test_import.py / test_maintenance.py 覆盖。
"""
from __future__ import annotations

import re
import unittest
from pathlib import Path

from call_history import config

ROOT = Path(config.BASE_DIR)


def _text(rel: str) -> str:
    return (ROOT / rel).read_text(encoding="utf-8")


def _active_keys(rel: str) -> set[str]:
    keys = set()
    for line in _text(rel).splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        keys.add(line.split("=", 1)[0].strip())
    return keys


def _ignore_rules(rel: str) -> set[str]:
    return {line.strip() for line in _text(rel).splitlines()
            if line.strip() and not line.strip().startswith("#")}


def _run_sh_default(var: str) -> str | None:
    """从 run.sh 的 VAR="${VAR:-默认值}" 动态取默认值，守卫不复制第二份字面量。

    允许默认值含嵌套变量（如 ${PROJECT_ROOT}/mysql_data）与行尾注释。
    """
    pattern = rf'(?m)^{re.escape(var)}="\$\{{{re.escape(var)}:-(.*)\}}"'
    matched = re.search(pattern, _text("run.sh"))
    return matched.group(1) if matched else None


class DeployConsistencyTest(unittest.TestCase):
    def test_requirements_and_constraints_are_pinned(self):
        lines = [l.strip() for l in _text("requirements.txt").splitlines() if l.strip()]
        self.assertTrue(lines)
        for line in lines:
            self.assertRegex(line, r"^[A-Za-z0-9_\[\]-]+==[0-9.]+$")
        constraints = [l.strip() for l in _text("constraints.txt").splitlines() if l.strip()]
        self.assertGreater(len(constraints), len(lines), "传递依赖必须全量锁定")
        for line in constraints:
            self.assertRegex(line, r"^[A-Za-z0-9_.-]+==[0-9][0-9A-Za-z.+!_-]*$")
        self.assertIn('pythonpath = ["."]', _text("pyproject.toml"))
        self.assertNotIn("[build-system]", _text("pyproject.toml"))

    def test_dockerfile_has_no_project_code_and_no_dev_deps(self):
        dockerfile = _text("Dockerfile")
        copies = [l.strip() for l in dockerfile.splitlines() if l.strip().startswith("COPY")]
        self.assertTrue(copies)
        for line in copies:
            self.assertRegex(line, r"^COPY (requirements|constraints)(-dev)?\.txt")
        for line in copies:
            self.assertNotIn("requirements-dev.txt", line)
        self.assertIn("-c /tmp/constraints.txt", dockerfile)
        self.assertIn("WORKDIR /app", dockerfile)
        self.assertIn("PYTHONPATH=/app", dockerfile)
        self.assertIn("EXPOSE 23456", dockerfile)
        self.assertIn("HEALTHCHECK", dockerfile)
        self.assertIn("/healthz", dockerfile)
        self.assertNotIn("pip install -e", dockerfile)
        self.assertNotRegex(dockerfile, r"(?m)^CMD ",
                            "镜像不含源码，不应有会误导裸跑的顶层 CMD")

    def test_test_image_is_separate(self):
        text = _text("Dockerfile.test")
        self.assertIn("FROM ${BASE_IMAGE}", text)
        self.assertIn("requirements-dev.txt", text)
        self.assertIn("-c /tmp/constraints.txt", text)

    def test_pip_index_is_shared_by_both_images(self):
        """两个镜像的 pip 源必须一致，避免测试镜像换源后依赖口径漂移。"""
        runtime, test_image = _text("Dockerfile"), _text("Dockerfile.test")
        index = "-i https://mirrors.cloud.tencent.com/pypi/simple"
        self.assertIn(index, runtime)
        self.assertIn(index, test_image)

    def test_api_mode_checks_port_contract(self):
        """api 可绕过 bootstrap 单独启动，端口契约校验必须挂在 start_resident。"""
        body = _text("run.sh").split("start_resident() {", 1)[1].split("\n}", 1)[0]
        self.assertIn("resolve_shard_count", body)
        self.assertIn("sync_api_port", body)

    def test_run_sh_mounts_root_at_app_and_injects_env(self):
        run_sh = _text("run.sh")
        self.assertIn('-v "${PROJECT_ROOT}:/app"', run_sh)
        self.assertIn('--env-file "$ENV_FILE"', run_sh)
        self.assertIn('--add-host "$ADD_HOST_OPT"', run_sh)
        self.assertIn('-e "SOURCE_REVISION=${SOURCE_REVISION}"', run_sh)
        self.assertIn('--user "${HOST_UID}:${HOST_GID}"', run_sh)
        self.assertIn('--pull "$PULL_POLICY"', run_sh)
        self.assertIn('docker stop -t "$STOP_TIMEOUT"', run_sh)
        self.assertIn("--restart \"$RESTART_POLICY\"", run_sh)
        self.assertIn("--no-healthcheck", run_sh)
        self.assertNotIn("WORKING_DIR", run_sh)
        self.assertIn("APP_TIMEZONE=", run_sh)
        self.assertIn("TZ=${TZ_VALUE}", run_sh)
        self.assertIn('run_once_container "$TEST_IMAGE" python3 -m pytest -q', run_sh)
        self.assertIn('startup_check "$name"', run_sh)

    def test_run_sh_modes_are_in_sync(self):
        run_sh = _text("run.sh")
        declared = set(re.search(r"MODES=\(([^)]*)\)", run_sh).group(1).split())
        case_block = run_sh.split('case "$MODE" in', 1)[1].split("\nesac", 1)[0]
        branches = set()
        for line in case_block.splitlines():
            matched = re.match(r"\s*([A-Za-z0-9_|\-*]+)\)", line)
            if matched:
                branches.update(p for p in matched.group(1).split("|") if p)
        branches = {p for p in branches if not p.startswith("-") and p != "*"}
        self.assertEqual(declared, branches)
        usage = run_sh.split("cat <<'EOF'", 1)[1].split("\nEOF", 1)[0]
        manual = _text("how_to_run.txt")
        for mode in declared:
            self.assertIn(mode, usage, f"usage() 缺少模式 {mode}")
            self.assertIn(mode, manual, f"how_to_run.txt 缺少模式 {mode}")

    def test_healthcheck_is_liveness_only(self):
        dockerfile = _text("Dockerfile")
        cmd = next(line for line in dockerfile.splitlines() if "CMD [" in line)
        self.assertIn("/healthz", cmd)
        self.assertNotIn("/readyz", cmd, "HEALTHCHECK 不应探 DB 就绪")

    def test_dockerignore_allowlist_covers_all_copy_sources(self):
        """白名单式 .dockerignore 的漏放行会让 COPY 在构建期静默失败，需守卫。"""
        allowed = {r[1:] for r in _ignore_rules(".dockerignore") if r.startswith("!")}
        copied = set()
        for rel in ("Dockerfile", "Dockerfile.test"):
            for line in _text(rel).splitlines():
                if line.strip().startswith("COPY"):
                    for token in line.strip().split()[1:]:
                        if token.endswith(".txt"):
                            copied.add(token)
        self.assertTrue(copied)
        self.assertTrue(copied <= allowed,
                        f"COPY 源未被 .dockerignore 放行: {sorted(copied - allowed)}")

    def test_run_sh_commands_match_module_entrypoints(self):
        run_sh = _text("run.sh")
        for cmd in ("python3 -m call_history.api",
                    "python3 -m call_history.cli --daemon",
                    "python3 -m call_history.cli --once --date",
                    "python3 -m call_history.cli --cleanup",
                    "python3 -m call_history.cli --check",
                    "python3 -m pytest -q"):
            self.assertIn(cmd, run_sh)
        self.assertNotIn("pip install -e", run_sh)

    def test_gitignore_keeps_runtime_artifacts_out(self):
        gi = _ignore_rules(".gitignore")
        core = {".idea/", ".vscode/", "*.iml", "__pycache__/", "*.py[cod]",
                "*.log", "*.part", "*.tmp", "build/", "dist/"}
        self.assertTrue(core <= gi, f".gitignore 缺少: {sorted(core - gi)}")
        self.assertNotIn(".env", gi, ".env 应作为项目文件保留")
        self.assertIn(".env.*", gi)
        self.assertIn("!.env.example", gi)

    def test_gitignore_covers_all_runtime_artifacts(self):
        gi = _ignore_rules(".gitignore")
        for rule in ("*.log", "*.part", "data/*.lock", "data/run.log.since",
                     "data/incoming/*", "data/archive/*", "docker_image/", "mysql_data/"):
            self.assertIn(rule, gi, f".gitignore 缺少运行时产物规则 {rule}")

    def test_readme_matches_registered_query_paths(self):
        """README 与 api.py 口径一致：只注册两个精确查询路径。"""
        api_src = _text("call_history/api.py")
        routes = set(re.findall(r'@app\.post\("([^"]+)"\)', api_src))
        self.assertEqual(routes, {"/api/callRecordEcho", "/api/multiCallRecordsEcho"})
        readme = _text("README.md")
        for path in routes:
            self.assertIn(path, readme)
        manual = _text("how_to_run.txt")
        for path in routes:
            self.assertIn(path, manual)

    def test_docs_describe_independent_cleanup_thread(self):
        manual = _text("how_to_run.txt")
        self.assertIn("独立清理线程", manual)

    def test_bootstrap_is_wired_into_default_up(self):
        """一键部署必须串起 load / 建容器 / 建表 / 启动，且挂在默认 up 上。"""
        run_sh = _text("run.sh")
        for frag in ('AUTO_BOOTSTRAP="${AUTO_BOOTSTRAP:-1}"',
                     "bootstrap_all",
                     "docker load -i",
                     '"${MYSQL_DATA_DIR}:/var/lib/mysql"',
                     '"${MYSQL_HOST_PORT}:3306"',
                     "mkdir -p \"$MYSQL_DATA_DIR\"",
                     "SELECT 1",  # 带鉴权就绪等待的实现串，不锁注释里的旧方案名
                     "CREATE DATABASE IF NOT EXISTS",
                     "CREATE USER IF NOT EXISTS",
                     "EXPECTED_SHARD_COUNT",
                     "resolve_shard_count",
                     "sync_api_port",
                     "python3 -m call_history.cli --init-db",
                     'ensure_image "$IMAGE" "$APP_IMAGE_FILE"',
                     "ensure_schema",
                     "两个常驻容器均已在运行，跳过启动"):
            self.assertIn(frag, run_sh, f"run.sh 缺少一键编排片段: {frag}")
        for var in ("MYSQL_ROOT_PASSWORD", "MYSQL_HOST_PORT", "MYSQL_DATA_DIR"):
            self.assertTrue(_run_sh_default(var), f"run.sh 应声明 {var} 默认值")
        up_block = run_sh.split("    up)", 1)[1].split("    api)", 1)[0]
        self.assertIn("bootstrap_all", up_block)
        self.assertIn('AUTO_BOOTSTRAP" == "1"', up_block)

    def test_bootstrap_docs_are_in_sync(self):
        """编排口径只在 how_to_run.txt 落字面量；usage() 与 README 指向它，避免多处重复。"""
        usage = _text("run.sh").split("cat <<'EOF'", 1)[1].split("\nEOF", 1)[0]
        manual = _text("how_to_run.txt")
        for frag in ("AUTO_BOOTSTRAP", "MYSQL_HOST_PORT", "MYSQL_DATA_DIR",
                     "IMAGE_DIR", "docker_image", "mysql_data",
                     _run_sh_default("MYSQL_ROOT_PASSWORD"),
                     _run_sh_default("MYSQL_HOST_PORT")):
            self.assertIn(frag, manual, f"运行手册缺少一键编排口径 {frag}")
        for name, text in (("usage()", usage), ("README.md", _text("README.md"))):
            self.assertIn("how_to_run.txt", text, f"{name} 应指向唯一运行手册")

    def test_run_sh_does_not_rewrite_env_file(self):
        """部署入口不写回版本库内 .env：避免并发覆盖与脏工作区。"""
        run_sh = _text("run.sh")
        self.assertNotIn("sed -i", run_sh)
        self.assertIn("请手工把 .env 的 MYSQL_PORT", run_sh)
        # 「不写回 .env」是行为约束，由 test_run_sh_behavior.py 的
        # test_bootstrap_reports_env_port_mismatch_without_rewriting 实测，不锁注释字面量

    def test_shard_count_has_single_source(self):
        """分表数只由 config.SHARD_COUNT 给出，run.sh 启动期解析、不设第二份默认值。"""
        run_sh = _text("run.sh")
        self.assertNotIn('EXPECTED_SHARD_COUNT="${EXPECTED_SHARD_COUNT:-', run_sh)
        self.assertIn("resolve_shard_count", run_sh)
        self.assertIn("config.SHARD_COUNT", run_sh)

    def test_seccomp_covers_mysql_container_too(self):
        """全局 --seccomp 必须对 MySQL 容器生效，且与所有应用容器共用同一判定。"""
        run_sh = _text("run.sh")
        self.assertIn('seccomp_args', run_sh)
        self.assertEqual(run_sh.count('SECCOMP_ARGS=(--security-opt "seccomp=${SECCOMP_OPT}")'),
                         1, "seccomp 判定应单点收口到 seccomp_args()，避免两处口径分叉")
        self.assertIn('DOCKER_ARGS+=("${SECCOMP_ARGS[@]}")', run_sh)
        # MySQL 容器创建分支必须展开 SECCOMP_ARGS
        mysql_block = run_sh.split("ensure_mysql_container()", 1)[1].split("wait_mysql_ready()", 1)[0]
        self.assertIn('"${SECCOMP_ARGS[@]}"', mysql_block)
        self.assertIn("seccomp_args", mysql_block)
        self.assertIn("HostConfig.SecurityOpt", mysql_block,
                      "已存在容器应核对 seccomp 口径并给出告警")
        expected = f"seccomp={_run_sh_default('SECCOMP_OPT')}"
        for name, text in (("usage()", run_sh),
                           ("how_to_run.txt", _text("how_to_run.txt")),
                           ("README.md", _text("README.md"))):
            self.assertIn(expected, text, f"{name} 缺少 MySQL seccomp 口径")

    def test_env_port_matches_bootstrap_mysql_port(self):
        """动态比对 run.sh 默认端口与 .env，换端口不必改守卫里的字面量。"""
        port = _run_sh_default("MYSQL_HOST_PORT")
        self.assertIsNotNone(port, "run.sh 应声明 MYSQL_HOST_PORT 默认值")
        self.assertIn(f"MYSQL_PORT={port}", _text(".env"))

    def test_api_port_contract_is_consistent(self):
        """API 端口：config.API_PORT / PORT_MAP 容器侧 / EXPOSE / HEALTHCHECK 同源校验。"""
        run_sh, dockerfile = _text("run.sh"), _text("Dockerfile")
        port = str(config.API_PORT)
        port_map = _run_sh_default("PORT_MAP")
        self.assertIsNotNone(port_map)
        self.assertEqual(port_map.rsplit(":", 1)[1], port,
                         "PORT_MAP 容器侧端口必须等于 config.API_PORT")
        self.assertIn(f"EXPOSE {port}", dockerfile)
        self.assertIn(f"127.0.0.1:{port}/healthz", dockerfile)
        self.assertIn("sync_api_port", run_sh, "运行时也要校验 PORT_MAP 与 API_PORT")

    def test_table_prefix_has_single_source(self):
        """表前缀只由 config.TABLE_PREFIX 给出，run.sh 启动期解析、不硬编码正则。"""
        run_sh = _text("run.sh")
        self.assertIn("config.TABLE_PREFIX", run_sh)
        self.assertIn("config.API_PORT", run_sh)
        self.assertIn("EXPECTED_TABLE_PREFIX", run_sh)
        self.assertIn("EXPECTED_API_PORT", run_sh)
        self.assertNotIn("REGEXP '^call_record_", run_sh,
                         "分表正则不应硬编码表前缀")
        self.assertIn("^${EXPECTED_TABLE_PREFIX}[0-9]+$", run_sh)

    def test_env_is_project_file_but_not_build_context(self):
        """.env 随项目提供（不被 git 忽略），但构建上下文无需它，不白名单放行。"""
        self.assertTrue((ROOT / ".env").is_file())
        self.assertNotIn(".env", _ignore_rules(".gitignore"))
        self.assertNotIn("!.env", _ignore_rules(".dockerignore"))

    def test_dockerignore_is_a_whitelist(self):
        """白名单式：只放行 5 个构建所需文件（2 个 Dockerfile 与 3 个依赖清单），其余一律不进构建上下文。"""
        di = _ignore_rules(".dockerignore")
        allowed = {"!Dockerfile", "!Dockerfile.test", "!requirements.txt",
                   "!requirements-dev.txt", "!constraints.txt"}
        self.assertIn("*", di)
        self.assertIn("**", di)
        self.assertEqual({r for r in di if r.startswith("!")}, allowed)
        self.assertFalse({r for r in di if not r.startswith("!")} - {"*", "**"})

    def test_env_and_template_are_isomorphic(self):
        real, template = _active_keys(".env"), _active_keys(".env.example")
        self.assertEqual(template, set(), ".env.example 应全为注释")
        self.assertTrue(set(config.REQUIRED_DEPLOY_KEYS) <= real,
                        ".env 必须注入全部部署必需连接参数")
        self.assertNotIn("SHARD_COUNT", real)
        for key in ("WINDOW_START", "POOL_SIZE", "SHARD_COUNT", "QUERY_WORKERS",
                    "CATCHUP_DAYS", "RETENTION_DAYS", "MIN_IMPORT_ROWS"):
            self.assertNotIn(key, real, f".env 不应覆盖策略参数 {key}")
        self.assertIn("host.docker.internal", _text(".env"),
                      "容器内 127.0.0.1 不可达宿主机 MySQL")

    def test_version_has_single_source(self):
        init = _text("call_history/__init__.py")
        api = _text("call_history/api.py")
        version = re.search(r'__version__ = "([^"]+)"', init).group(1)
        self.assertIn("from . import __version__", api)
        self.assertIn("version=__version__", api)
        self.assertNotIn(f'"{version}"', api, "api.py 不应重复硬编码版本号")
        self.assertNotIn("version =", _text("pyproject.toml"))

    def test_run_sh_checks_only_container_modes(self):
        """时区/引号一致性校验不得拦住 logs / stop 这类纯运维动作。"""
        run_sh = _text("run.sh")
        self.assertIn('"$MODE" != "logs"', run_sh)
        self.assertIn('"$MODE" != "stop"', run_sh)
        self.assertIn("check_timezone_consistency", run_sh)
        self.assertIn("reject_quoted_env_values", run_sh)
        self.assertIn("docker --env-file 不剥离引号", run_sh)

    def test_up_restarts_containers_independently(self):
        """up 必须逐容器判状态：一个挂掉时不能被另一个 running 挡住。"""
        up_block = _text("run.sh").split("    up)", 1)[1].split("    api)", 1)[0]
        for frag in ("查询容器已在运行，跳过启动", "导入容器已在运行，跳过启动",
                     "started=$((started + 1))", "两个常驻容器均已在运行，跳过启动"):
            self.assertIn(frag, up_block, f"up 分支缺少逐容器幂等片段: {frag}")

    def test_probe_wait_is_outside_import_lock(self):
        """就绪轮询只能发生在导入锁之外，锁内只做单次下载。"""
        src = _text("call_history/sftp_import.py")
        self.assertIn("def wait_for_remote_ready", src)
        self.assertIn("def download_daily_file", src)
        body = src.split("def import_file(", 1)[1]
        self.assertLess(body.index("wait_for_remote_ready("),
                        body.index("file_lock.import_lock()"),
                        "锁外必须先完成就绪等待")
        self.assertLess(body.index("file_lock.import_lock()"),
                        body.index("download_daily_file("),
                        "锁内才允许单次下载")
        self.assertIn("sig=sig", body)

    def test_min_import_rows_is_guarded_as_single_source(self):
        """有效行数下限是配置真源，且不落进 .env 的策略覆盖。"""
        self.assertGreater(config.MIN_IMPORT_ROWS, 0)
        self.assertIn("MIN_IMPORT_ROWS 必须大于 0", _text("call_history/config.py"))
        self.assertIn("MIN_IMPORT_ROWS =", _text("call_history/config.py"))
        self.assertIn("# MIN_IMPORT_ROWS=", _text(".env.example"))
        self.assertNotIn("MIN_IMPORT_ROWS", _active_keys(".env"))

    def test_referenced_files_exist(self):
        for rel in ("Dockerfile", "Dockerfile.test", "constraints.txt",
                    "run.sh", "requirements.txt", "requirements-dev.txt",
                    "pyproject.toml", "README.md", "how_to_run.txt", ".env.example",
                    ".dockerignore", ".gitignore",
                    "docs/schema.md",
                    "call_history/__init__.py", "call_history/cli.py",
                    "call_history/api.py", "call_history/config.py",
                    "call_history/db.py", "call_history/sftp_import.py",
                    "call_history/maintenance.py", "call_history/file_lock.py",
                    "call_history/logging_setup.py", "call_history/deps.py",
                    "tests/conftest.py", "tests/fakes.py"):
            with self.subTest(path=rel):
                self.assertTrue((ROOT / rel).is_file(), f"缺少 {rel}")

    def test_root_has_no_loose_python_modules(self):
        loose = sorted(p.name for p in ROOT.glob("*.py"))
        self.assertEqual(loose, [], f"根目录不应有游离模块: {loose}")

    def test_package_uses_relative_imports(self):
        pkg = ROOT / "call_history"
        for name in ("cli.py", "api.py", "db.py", "sftp_import.py", "file_lock.py",
                     "maintenance.py"):
            src = (pkg / name).read_text(encoding="utf-8")
            self.assertNotRegex(src, r"^import (config|db|file_lock|sftp_import|logging_setup)$",
                                name)

    def test_base_dir_points_to_project_root(self):
        self.assertTrue((ROOT / "pyproject.toml").is_file())
        self.assertTrue((ROOT / "call_history").is_dir())
        self.assertFalse((ROOT / "src").exists(), "源码包应直接位于项目根")
        self.assertTrue((ROOT / "Dockerfile").is_file())
        self.assertTrue((ROOT / "run.sh").is_file())


if __name__ == "__main__":
    unittest.main()
