"""离线回归的公共环境：注入占位部署变量，模拟 run.sh --env-file 的注入路径。

config.validate_runtime() 要求部署连接参数确实来自环境变量（不静默回落内置默认值），
故测试侧在 config 被 import 前统一注入。这里只用占位值：测试验证的是「已注入」
这一事实，不复制 .env 的真实连接值，避免第二份配置真源。
"""
from __future__ import annotations

import os

_DEPLOY_ENV = {
    "APP_TIMEZONE": "Asia/Shanghai",
    "SFTP_HOST": "sftp.example.invalid",
    "SFTP_USER": "test-user",
    "SFTP_PASSWORD": "test-password",
    "SFTP_REMOTE_DIR": "/test/remote",
    "MYSQL_HOST": "mysql.example.invalid",
    "MYSQL_USER": "test-user",
    "MYSQL_PASSWORD": "test-password",
    "MYSQL_DB": "test_db",
}

for _key, _value in _DEPLOY_ENV.items():
    os.environ.setdefault(_key, _value)
