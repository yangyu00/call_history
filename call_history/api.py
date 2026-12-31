"""
FastAPI 查询服务，监听 23456（容器由 run.sh -p 映射）。

POST /api/callRecordEcho         {"phone_number": "15020868271"}      -> {"results": [流水号...]}
POST /api/multiCallRecordsEcho   {"phone_numbers": ["...", "..."]}    -> {"results": {"手机号": [流水号...]}}
GET  /healthz                    进程级存活探针（不探 DB，DB 抖动不标 unhealthy）
GET  /readyz                     DB 级就绪探针（探 MySQL，供编排/排障使用）
GET  /ops/status                 版本号 + 源码指纹 + 清理闭环 + 导入可观测状态

只注册 /api/callRecordEcho 与 /api/multiCallRecordsEcho 两个精确查询路径。
两个接口返回的所有流水号均按 call_serial 倒序（由新到旧），单号最多 QUERY_LIMIT 条，
单次查询最长等待 QUERY_TIMEOUT_SECONDS 秒（504）；在途容量满载由非阻塞
信号量立即拒绝（QueryBusy -> 503），不会卡住事件循环拖死超时与探针，
PyMySQL 连接级超时兜住 wait_for 取消后仍挂住的线程。
流水号前 8 位固定为 YYYYMMDD，故一维倒序即「日期新→旧、同日流水号大→小」。

查询直接 await db.query_serials（内部用显式 ThreadPoolExecutor 限流）；
/readyz 与 /ops/status 的同步调用走线程池。
"""
from __future__ import annotations

import asyncio
import logging
import os
import sys
from typing import Annotated

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel, Field

from . import __version__, config, db, deps
from .logging_setup import setup_logging

logger = logging.getLogger(__name__)

app = FastAPI(title="call_history", version=__version__, docs_url="/docs")

Phone = Annotated[str, Field(min_length=1, max_length=config.PHONE_MAX_LEN)]


class SingleRequest(BaseModel):
    phone_number: Phone


class MultiRequest(BaseModel):
    phone_numbers: list[Phone] = Field(..., min_length=1, max_length=config.MAX_PHONE_NUMBERS)


@app.get("/healthz")
async def healthz():
    """进程级存活探针：镜像 HEALTHCHECK 用它，不把 DB 抖动放大成容器重启。"""
    return {"status": "ok"}


@app.get("/readyz")
async def readyz():
    """DB 级就绪探针：编排排障显式调用，不参与容器 HEALTHCHECK。"""
    try:
        await run_in_threadpool(db.ping)
    except Exception as exc:  # noqa: BLE001
        logger.warning("就绪检查失败: %s", exc)
        raise HTTPException(status_code=503, detail="db unavailable") from exc
    return {"status": "ready"}


@app.get("/ops/status")
async def ops_status():
    """清理闭环与运行版本的可观测出口。"""
    try:
        info = await run_in_threadpool(db.cleanup_status)
        imp = await run_in_threadpool(db.import_status)
    except Exception as exc:  # noqa: BLE001
        logger.warning("运维状态读取失败: %s", exc)
        raise HTTPException(status_code=503, detail="ops status unavailable") from exc
    return {
        "version": __version__,
        "source_revision": os.getenv("SOURCE_REVISION", "unknown"),
        "app_timezone": config.APP_TIMEZONE,
        "cleanup": info,
        "import": imp,
    }


async def _await_query(phones: list[str], label: str) -> dict[str, list[str]]:
    """两个查询接口共用的超时 / 过载 / 异常收敛口径，避免逐 handler 复制。"""
    try:
        return await asyncio.wait_for(
            db.query_serials(phones), timeout=config.QUERY_TIMEOUT_SECONDS)
    except asyncio.TimeoutError as exc:
        logger.warning("%s查询超时 count=%d limit=%ss", label, len(phones),
                       config.QUERY_TIMEOUT_SECONDS)
        raise HTTPException(status_code=504, detail="查询超时") from exc
    except db.QueryBusy as exc:
        logger.warning("%s查询在途容量已满 count=%d: %s", label, len(phones), exc)
        raise HTTPException(status_code=503, detail="查询过载") from exc
    except Exception as exc:  # noqa: BLE001
        logger.exception("%s查询失败 count=%d", label, len(phones))
        raise HTTPException(status_code=500, detail="查询失败") from exc


@app.post("/api/callRecordEcho")
async def call_record_echo(req: SingleRequest):
    phone = req.phone_number.strip()
    if not phone:
        raise HTTPException(status_code=422, detail="phone_number 不能为空")
    result = await _await_query([phone], "单号")
    return {"results": result.get(phone, [])}


@app.post("/api/multiCallRecordsEcho")
async def multi_call_records_echo(req: MultiRequest):
    phones = [p.strip() for p in req.phone_numbers if p and p.strip()]
    if not phones:
        raise HTTPException(status_code=422, detail="phone_numbers 不能为空")
    result = await _await_query(phones, "批量")
    # 请求中的号码全部作为 key 返回，无记录的给空列表
    return {"results": {p: result.get(p, []) for p in phones}}


def main() -> None:
    """查询服务入口：python -m call_history.api（run.sh api 模式）。"""
    setup_logging()
    try:
        config.validate_runtime()  # API 只校验运行时必需项，不导入窗口参数
        dep_lines = deps.verify()  # 镜像依赖 ↔ 挂卷代码契约
        logger.info("依赖契约校验通过: %s", ", ".join(dep_lines))
    except (config.ConfigurationError, deps.DependencyError) as exc:
        print(f"配置/依赖错误: {exc}", file=sys.stderr)
        sys.exit(2)
    uvicorn.run(app, host=config.API_HOST, port=config.API_PORT, workers=1)


if __name__ == "__main__":
    main()
