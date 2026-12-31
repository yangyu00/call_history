"""共享的假连接/游标：记录实际执行的 SQL 与参数，供各测试文件复用。"""
from __future__ import annotations


class RecCursor:
    def __init__(self, sink, fetchone=None, fetchall=None):
        self.sink = sink
        self._fetchone = fetchone
        self._fetchall = fetchall
        self.rowcount = 0
        self.last_sql = ""

    def execute(self, sql, args=None):
        self.last_sql = sql
        self.sink.append((sql, args))
        self.rowcount = 0

    def executemany(self, sql, rows):
        self.last_sql = sql
        rows = list(rows)
        self.sink.append((sql, rows))
        self.rowcount = len(rows)

    def fetchone(self):
        if callable(self._fetchone):
            return self._fetchone(self.last_sql)
        return self._fetchone

    def fetchall(self):
        if callable(self._fetchall):
            return self._fetchall(self.last_sql)
        return self._fetchall if self._fetchall is not None else []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class RecConn:
    def __init__(self, sink, fetchone=None, fetchall=None):
        self.sink = sink
        self._fetchone = fetchone
        self._fetchall = fetchall
        self.commits = 0

    def cursor(self):
        return RecCursor(self.sink, self._fetchone, self._fetchall)

    def commit(self):
        self.commits += 1

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False
