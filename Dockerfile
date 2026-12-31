# call_history 运行时镜像：只提供运行环境，不含任何项目代码 / 配置 / 脚本 / 文档。
# 运行期由 run.sh 的 -v <项目根>:/app 挂卷覆盖 /app，源码、.env、data/ 均由宿主机提供；
# 改代码无需重建镜像，镜像 tag 与运行代码版本没有绑定关系。
FROM docker.1ms.run/library/python:3.12-slim

# 业务窗口、文件名日期与 import_log 时间戳按 Asia/Shanghai 墙钟计算
RUN apt-get update \
    && apt-get install -y --no-install-recommends tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /app

WORKDIR /app

# 依赖层单独成层：constraints.txt 锁全量传递依赖，保证镜像可复现构建。
# dev 依赖不进运行时镜像，由 Dockerfile.test 基于本镜像单独叠加。
COPY requirements.txt constraints.txt /tmp/
RUN pip install --no-cache-dir \
      -i https://mirrors.cloud.tencent.com/pypi/simple \
      -c /tmp/constraints.txt -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt /tmp/constraints.txt

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUTF8=1 \
    TZ=Asia/Shanghai \
    APP_TIMEZONE=Asia/Shanghai \
    HOME=/app \
    PYTHONPATH=/app

# 查询服务监听端口；run.sh api 模式用 -p 映射。其余容器均由 run.sh 加 --no-healthcheck
EXPOSE 23456

# 只对 api 常驻容器有效：/healthz 仅进程级存活，不探 DB；DB 就绪用 /readyz
HEALTHCHECK --interval=60s --timeout=10s --start-period=10s --retries=3 \
    CMD ["python3", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:23456/healthz', timeout=5)"]

# 镜像 USER 0:0；运行时由 run.sh 的 --user "${HOST_UID}:${HOST_GID}" 覆盖，
# 保证往挂载卷 data/ 写 .part / 归档 / 锁文件时属主与宿主机一致。
USER 0:0

# 无 CMD：镜像内不含源码，裸跑必然 ModuleNotFoundError。所有容器命令由 run.sh 显式给出。
