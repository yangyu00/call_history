"""运行镜像依赖 ↔ 挂卷代码契约校验（启动期 fail fast）。

镜像只提供运行环境，代码由 `-v <项目根>:/app` 挂卷提供，两者独立构建。
本模块在 API / CLI 启动前比对挂卷 requirements.txt 与镜像内已安装的顶层依赖版本，
不一致直接拒绝启动；只读本地文件与元数据，不连任何外部服务。
"""
from __future__ import annotations

import importlib.metadata as md
import re

from . import config


class DependencyError(RuntimeError):
    """镜像依赖与挂卷代码契约不一致。"""


_LINE = re.compile(r"^([A-Za-z0-9_.-]+)(?:\[[A-Za-z0-9_,.-]+\])?==([0-9][0-9A-Za-z.+!_-]*)$")


def expected_requirements() -> dict[str, str]:
    """解析挂卷 requirements.txt，返回 {规范化包名: 锁定版本}。"""
    text = (config.BASE_DIR / "requirements.txt").read_text(encoding="utf-8")
    out: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        matched = _LINE.fullmatch(line)
        if not matched:
            raise DependencyError(f"requirements.txt 非法行: {line!r}")
        name = matched.group(1).lower().replace("_", "-")
        out[name] = matched.group(2)
    if not out:
        raise DependencyError("requirements.txt 为空，无法校验镜像依赖")
    return out


def expected_constraints() -> dict[str, str]:
    """解析挂卷 constraints.txt，返回 {规范化包名: 锁定版本}。"""
    text = (config.BASE_DIR / "constraints.txt").read_text(encoding="utf-8")
    out: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        matched = _LINE.fullmatch(line)
        if not matched:
            raise DependencyError(f"constraints.txt 非法行: {line!r}")
        name = matched.group(1).lower().replace("_", "-")
        out[name] = matched.group(2)
    if not out:
        raise DependencyError("constraints.txt 为空，无法校验传递依赖锁定")
    return out


def installed_versions(names) -> dict[str, str | None]:
    """读取镜像内已安装版本；未安装返回 None（由 verify 汇总报错）。"""
    got: dict[str, str | None] = {}
    for name in names:
        try:
            got[name] = md.version(name)
        except md.PackageNotFoundError:
            got[name] = None
    return got


def verify() -> list[str]:
    """校验通过返回锁定清单；失败抛 DependencyError，由入口转成退出码 2。"""
    expected = expected_requirements()
    pinned = expected_constraints()
    got = installed_versions(expected)
    bad = [f"{name}: 期望 {version}，镜像内 {got[name] or '未安装'}"
           for name, version in expected.items() if got[name] != version]
    # 镜像 tag 与挂卷代码无绑定关系：至少保证顶层依赖在 constraints.txt 中
    # 有同一版本的锁定记录，避免镜像重建后传递依赖静默漂移。
    bad += [f"{name}: requirements.txt 锁 {version}，constraints.txt 锁 {pinned[name]}"
            for name, version in expected.items()
            if name in pinned and pinned[name] != version]
    bad += [f"{name}: constraints.txt 缺失顶层依赖锁定"
            for name in expected if name not in pinned]
    # 传递依赖也要防漂移：constraints.txt 里「镜像内确实装了」的包逐一比对。
    # dev 依赖只进 TEST_IMAGE、运行时镜像没有它们，未安装项跳过而非报错。
    pinned_got = installed_versions(pinned)
    bad += [f"传递依赖 {name}: 期望 {version}，镜像内 {pinned_got.get(name)}"
            for name, version in pinned.items()
            if name not in expected and pinned_got.get(name) is not None
            and pinned_got[name] != version]
    if bad:
        raise DependencyError("镜像依赖与挂卷 requirements.txt 不一致：\n  - "
                              + "\n  - ".join(bad))
    return [f"{name}=={version}" for name, version in expected.items()]
