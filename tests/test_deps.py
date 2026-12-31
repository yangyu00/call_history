"""启动期依赖契约：镜像已装版本必须匹配挂卷 requirements.txt。"""
from __future__ import annotations

import pytest

from call_history import deps


def test_expected_requirements_are_pinned_and_normalized():
    expected = deps.expected_requirements()
    assert expected
    assert all("==" not in name and name == name.lower() for name in expected)
    assert "uvicorn" in expected  # uvicorn[standard] 的 extras 被剥离
    assert "pymysql" in expected  # 规范化大小写


def test_verify_accepts_matching_install(monkeypatch):
    expected = deps.expected_requirements()
    monkeypatch.setattr(deps, "installed_versions", lambda names: dict(expected))
    assert deps.verify() == [f"{n}=={v}" for n, v in expected.items()]


def test_verify_rejects_version_mismatch(monkeypatch):
    expected = deps.expected_requirements()
    broken = dict(expected)
    first = next(iter(broken))
    broken[first] = "0.0.0"
    monkeypatch.setattr(deps, "installed_versions", lambda names: broken)
    with pytest.raises(deps.DependencyError, match=first):
        deps.verify()


def test_verify_rejects_missing_package(monkeypatch):
    broken = {name: None for name in deps.expected_requirements()}
    monkeypatch.setattr(deps, "installed_versions", lambda names: broken)
    with pytest.raises(deps.DependencyError, match="未安装"):
        deps.verify()


def test_constraints_lock_top_level_deps_consistently():
    pinned = deps.expected_constraints()
    for name, version in deps.expected_requirements().items():
        assert pinned.get(name) == version, f"{name} 在 constraints.txt 中未锁定同一版本"


def test_verify_rejects_constraints_mismatch(monkeypatch):
    pinned = deps.expected_constraints()
    first = next(iter(deps.expected_requirements()))
    pinned[first] = "0.0.0"
    monkeypatch.setattr(deps, "expected_constraints", lambda: pinned)
    monkeypatch.setattr(deps, "installed_versions",
                        lambda names: dict(deps.expected_requirements()))
    with pytest.raises(deps.DependencyError, match="constraints.txt"):
        deps.verify()


def test_installed_versions_reads_metadata(monkeypatch):
    monkeypatch.setattr(deps.md, "version",
                        lambda name: {"uvicorn": "0.58.0"}.get(name) or _missing(name))
    got = deps.installed_versions(["uvicorn", "definitely-not-installed-xyz"])
    assert got["uvicorn"] == "0.58.0"
    assert got["definitely-not-installed-xyz"] is None


def _missing(name):
    raise deps.md.PackageNotFoundError(name)
