"""run.sh 行为回归：用 fake docker 覆盖编排边界，不依赖真实 Docker / MySQL / SFTP。

部署一致性守卫（test_deploy_consistency.py）只做字面量断言，防得住口径漂移、
防不住「api 在跑、importer 挂了」这类组合行为。这里补的是行为层。
"""
from __future__ import annotations

import os
import subprocess
from pathlib import Path

from call_history import config

ROOT = Path(config.BASE_DIR)
RUN_SH = ROOT / "run.sh"

FAKE_DOCKER = r"""#!/usr/bin/env bash
printf '%s\n' "$*" >> "${FAKE_DOCKER_LOG:?}"
_api="${FAKE_API_NAME:-call_history-api}"
_imp="${FAKE_IMPORTER_NAME:-call_history-importer}"
state_of() {
    case "$1" in
        "$_api") echo "${FAKE_API_STATE:-missing}" ;;
        "$_imp") echo "${FAKE_IMPORTER_STATE:-missing}" ;;
        *) echo missing ;;
    esac
}
case "$1" in
    inspect)
        if [[ "$2" == "-f" ]]; then
            fmt="$3"; name="${!#}"; st="$(state_of "$name")"
            [[ "$st" == "missing" ]] && exit 1
            if [[ "$fmt" == *RestartCount* ]]; then echo 0; else echo "$st"; fi
            exit 0
        fi
        name="${!#}"; st="$(state_of "$name")"
        [[ "$st" == "missing" ]] && exit 1
        exit 0
        ;;
    run)
        case "$*" in
            *"python3 -c"*) printf '100\ncall_record_\n23456\n' ;;
            *) echo fakecontainerid ;;
        esac
        ;;
    *) exit 0 ;;
esac
"""


def _run(mode, tmp_path, *, env_file=None, tz="Asia/Shanghai", states=None,
         env_extra=None):
    bindir = tmp_path / "bin"
    bindir.mkdir(exist_ok=True)
    stub = bindir / "docker"
    stub.write_text(FAKE_DOCKER, encoding="utf-8")
    stub.chmod(0o755)
    log = tmp_path / "docker.calls"
    log.write_text("", encoding="utf-8")

    env = os.environ.copy()
    env.update({
        "PATH": f"{bindir}:{env['PATH']}",
        "AUTO_BOOTSTRAP": "0",              # 跳过一键编排，只测应用容器编排
        "STARTUP_CHECK_SECONDS": "0",
        "FAKE_DOCKER_LOG": str(log),
        "ENV_FILE": str(env_file or ROOT / ".env"),
        "CH_RUN_LOG": str(tmp_path / "run.log"),
        "TZ": tz,
        "FAKE_API_NAME": "call_history-api",
        "FAKE_IMPORTER_NAME": "call_history-importer",
        "FAKE_API_STATE": (states or {}).get("api", "missing"),
        "FAKE_IMPORTER_STATE": (states or {}).get("importer", "missing"),
    })
    env.update(env_extra or {})
    proc = subprocess.run(["bash", str(RUN_SH), *mode], cwd=str(ROOT), env=env,
                          capture_output=True, text=True, timeout=30)
    return proc, log.read_text(encoding="utf-8").splitlines()


def test_bash_syntax_is_valid():
    proc = subprocess.run(["bash", "-n", str(RUN_SH)], capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr


def test_up_restarts_only_the_missing_container(tmp_path):
    """一个常驻容器挂掉时，必须只补起它，不能被另一个 running 挡住。"""
    proc, calls = _run(["up"], tmp_path,
                       states={"api": "running", "importer": "missing"})
    assert proc.returncode == 0, proc.stderr
    runs = [c for c in calls if c.startswith("run ")]
    assert len(runs) == 1 and "--daemon" in runs[0]
    assert "查询容器已在运行，跳过启动" in proc.stdout


def test_up_skips_when_both_running(tmp_path):
    proc, calls = _run(["up"], tmp_path,
                       states={"api": "running", "importer": "running"})
    assert proc.returncode == 0, proc.stderr
    assert not [c for c in calls if c.startswith("run ")]
    assert "两个常驻容器均已在运行，跳过启动" in proc.stdout


def test_stop_is_not_blocked_by_local_timezone(tmp_path):
    """运维 shell 的本地 TZ 不该让「停服务」被 exit 2 拦住。"""
    proc, calls = _run(["stop"], tmp_path, tz="UTC",
                       states={"api": "running", "importer": "running"})
    assert proc.returncode == 0, proc.stderr
    assert any(c.startswith("stop -t ") for c in calls)


def test_logs_is_not_blocked_by_local_timezone(tmp_path):
    proc, calls = _run(["logs", "api"], tmp_path, tz="UTC",
                       states={"api": "running"})
    assert proc.returncode == 0, proc.stderr
    assert any(c.startswith("logs -f") for c in calls)


def test_container_mode_rejects_timezone_mismatch(tmp_path):
    """真正要起容器的模式仍执行时区一致性校验。"""
    proc, calls = _run(["check"], tmp_path, tz="UTC")
    assert proc.returncode == 2
    assert "APP_TIMEZONE" in proc.stderr
    assert not [c for c in calls if c.startswith("run ")]


def test_api_mode_validates_port_contract(tmp_path):
    """api 绕过 bootstrap 单独启动，也要拦住 PORT_MAP 容器侧端口错配。"""
    proc, calls = _run(["api"], tmp_path, env_extra={"PORT_MAP": "23456:99999"})
    assert proc.returncode == 2
    assert "PORT_MAP" in proc.stderr
    assert not [c for c in calls if c.startswith("run ") and "--restart" in c]


def test_api_mode_starts_with_matching_port(tmp_path):
    proc, calls = _run(["api"], tmp_path, env_extra={"PORT_MAP": "23456:23456"})
    assert proc.returncode == 0, proc.stderr
    runs = [c for c in calls if c.startswith("run ") and "--restart" in c]
    assert len(runs) == 1 and "-p 23456:23456" in runs[0]


def test_bootstrap_reports_env_port_mismatch_without_rewriting(tmp_path):
    """一键编排遇 MYSQL_PORT 错配时报错退出，且不写回 .env（行为层守卫）。"""
    envf = tmp_path / ".env"
    before = (ROOT / ".env").read_text(encoding="utf-8")
    envf.write_text(before, encoding="utf-8")
    proc, _calls = _run(["up"], tmp_path, env_file=envf,
                        env_extra={"AUTO_BOOTSTRAP": "1", "MYSQL_HOST_PORT": "99999"})
    assert proc.returncode == 2
    assert "MYSQL_PORT" in proc.stderr
    assert envf.read_text(encoding="utf-8") == before


def test_quoted_env_value_is_rejected(tmp_path):
    """docker --env-file 不剥离引号，禁止 .env 用引号造成静默错位。"""
    envf = tmp_path / ".env"
    envf.write_text('APP_TIMEZONE=Asia/Shanghai\nMYSQL_PORT="23608"\n', encoding="utf-8")
    proc, calls = _run(["up"], tmp_path, env_file=envf)
    assert proc.returncode == 2
    assert "引号" in proc.stderr
    assert not [c for c in calls if c.startswith("run ")]
