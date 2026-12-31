"""
跨进程导入互斥：默认 fcntl 非阻塞文件锁，可选 MySQL GET_LOCK 后端。

容器部署下常驻 importer 容器与一次性 `--once` 补导容器同宿主机内核、共享
同一份 `-v <项目根>:/app` bind mount，fcntl 锁跨容器有效。仅靠 import_log 的
done 检查会在两个进程之间留出竞态窗口，因此用内核文件锁把「状态 CAS → 下载 →
入库 → 归档 → 标记」整段包起来。就绪轮询留在锁外（sftp_import.wait_for_remote_ready），
否则 85 分钟生成窗口会长期占锁、手工补导一直拿到退出码 75。

多主机 / K8s 多副本不共享内核与 bind mount 时，设 IMPORT_LOCK_BACKEND=mysql 改用
MySQL 会话级 advisory lock：GET_LOCK(name, 0) 非阻塞，临界区全程持有同一条连接，
退出时 RELEASE_LOCK 后归还连接池；锁名带项目前缀，避免与其他系统撞名。
两种后端都保证「容器退出时锁自动释放」：fcntl 由内核释放，GET_LOCK 随会话断开释放。

fcntl 后端的锁文件目录为 config.LOCAL_INCOMING_DIR.parent（默认 BASE_DIR/data），
若通过环境变量把 incoming 目录移出共享挂卷，fcntl 会失效（只剩 import_log CAS 兜底），
此时应切到 mysql 后端。
"""
from __future__ import annotations

import fcntl
from contextlib import contextmanager

from . import config


@contextmanager
def _fcntl_lock():
    lock_dir = config.LOCAL_INCOMING_DIR.parent
    lock_dir.mkdir(parents=True, exist_ok=True)
    path = lock_dir / config.IMPORT_LOCK_NAME
    with open(path, "a+") as fh:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            acquired = True
        except BlockingIOError:
            acquired = False
        try:
            yield acquired
        finally:
            if acquired:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


@contextmanager
def _mysql_lock():
    from . import db  # 延迟导入：db 不依赖 file_lock，避免循环

    name = f"call_history:{config.IMPORT_LOCK_NAME}"
    with db.connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT GET_LOCK(%s, 0)", (name,))
            row = cur.fetchone()
        acquired = bool(row and row[0] == 1)
        try:
            yield acquired
        finally:
            if acquired:
                with conn.cursor() as cur:
                    cur.execute("SELECT RELEASE_LOCK(%s)", (name,))


@contextmanager
def import_lock():
    """返回 True 表示拿到锁；False 表示已有导入进程在运行。"""
    backend = _mysql_lock if config.IMPORT_LOCK_BACKEND == "mysql" else _fcntl_lock
    with backend() as acquired:
        yield acquired
