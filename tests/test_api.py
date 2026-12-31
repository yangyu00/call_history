"""API 契约：用假的 async query_serials 替换数据库访问，验证出入参与路径。"""
from fastapi.testclient import TestClient

from call_history import api, config, db

client = TestClient(api.app)


def test_single_endpoint(monkeypatch):
    async def fake(phones):
        return {phones[0]: ["2026122900001", "2026122800002"]}
    monkeypatch.setattr(db, "query_serials", fake)
    r = client.post("/api/callRecordEcho", json={"phone_number": "15020868271"})
    assert r.status_code == 200
    assert r.json() == {"results": ["2026122900001", "2026122800002"]}


def test_multi_endpoint(monkeypatch):
    async def fake(phones):
        return {p: ([f"{p}-new", f"{p}-old"] if p == "13734384951" else [])
                for p in phones}
    monkeypatch.setattr(db, "query_serials", fake)
    r = client.post("/api/multiCallRecordsEcho",
                    json={"phone_numbers": ["13734384951", "13658622721"]})
    assert r.status_code == 200
    assert r.json() == {"results": {
        "13734384951": ["13734384951-new", "13734384951-old"],
        "13658622721": [],
    }}


def test_validation():
    assert client.post("/api/callRecordEcho", json={}).status_code == 422
    assert client.post("/api/multiCallRecordsEcho", json={"phone_numbers": []}).status_code == 422


def test_healthz_is_liveness_only(monkeypatch):
    """DB 抖动不得让 HEALTHCHECK 标 unhealthy。"""
    monkeypatch.setattr(db, "ping", lambda: (_ for _ in ()).throw(RuntimeError("db down")))
    assert client.get("/healthz").json() == {"status": "ok"}


def test_readyz_probes_db(monkeypatch):
    monkeypatch.setattr(db, "ping", lambda: None)
    assert client.get("/readyz").json() == {"status": "ready"}

    def boom():
        raise RuntimeError("db down")
    monkeypatch.setattr(db, "ping", boom)
    assert client.get("/readyz").status_code == 503


def test_query_exception_returns_500(monkeypatch):
    async def boom(phones):
        raise RuntimeError("db down")
    monkeypatch.setattr(db, "query_serials", boom)
    assert client.post("/api/callRecordEcho",
                       json={"phone_number": "15020868271"}).status_code == 500


def test_query_busy_returns_503(monkeypatch):
    async def busy(phones):
        raise db.QueryBusy("查询在途容量已满")

    monkeypatch.setattr(db, "query_serials", busy)
    assert client.post("/api/callRecordEcho",
                       json={"phone_number": "15020868271"}).status_code == 503
    assert client.post("/api/multiCallRecordsEcho",
                       json={"phone_numbers": ["15020868271"]}).status_code == 503


def test_ops_status_exposes_version_and_cleanup_state(monkeypatch):
    monkeypatch.setattr(db, "cleanup_status", lambda: {"state": "ok", "due": False,
                                                       "seconds": 42, "deleted": 123})
    monkeypatch.setattr(db, "import_status", lambda: {"states": {"done": 3},
                                                      "exhausted": [], "recent_failures": []})
    monkeypatch.setenv("SOURCE_REVISION", "abc1234")
    body = client.get("/ops/status").json()
    assert body["version"] == api.__version__
    assert body["source_revision"] == "abc1234"
    assert body["app_timezone"] == config.APP_TIMEZONE
    assert body["cleanup"]["seconds"] == 42
    assert body["import"]["states"] == {"done": 3}


def test_ops_status_returns_503_when_import_status_unavailable(monkeypatch):
    monkeypatch.setattr(db, "cleanup_status", lambda: {"state": "ok"})

    def boom():
        raise RuntimeError("db down")
    monkeypatch.setattr(db, "import_status", boom)
    assert client.get("/ops/status").status_code == 503


def test_ops_status_returns_503_when_db_unavailable(monkeypatch):
    def boom():
        raise RuntimeError("db down")
    monkeypatch.setattr(db, "cleanup_status", boom)
    assert client.get("/ops/status").status_code == 503


def test_multi_endpoint_enforces_same_phone_length(monkeypatch):
    async def fake(phones):
        return {p: [] for p in phones}
    monkeypatch.setattr(db, "query_serials", fake)
    too_long = "1" * (config.PHONE_MAX_LEN + 1)
    assert client.post("/api/multiCallRecordsEcho",
                       json={"phone_numbers": ["13734384951", too_long]}).status_code == 422
    assert client.post("/api/callRecordEcho",
                       json={"phone_number": too_long}).status_code == 422


def test_query_paths_are_registered():
    """只注册两个精确查询路径。"""
    paths = {getattr(r, "path", "") for r in api.app.routes}
    assert "/api/callRecordEcho" in paths
    assert "/api/multiCallRecordsEcho" in paths


def test_query_timeout_returns_504(monkeypatch):
    import asyncio

    async def slow(phones):
        await asyncio.sleep(10)
        return {}

    monkeypatch.setattr(db, "query_serials", slow)
    monkeypatch.setattr(config, "QUERY_TIMEOUT_SECONDS", 0.01)
    assert client.post("/api/callRecordEcho",
                       json={"phone_number": "15020868271"}).status_code == 504
    assert client.post("/api/multiCallRecordsEcho",
                       json={"phone_numbers": ["15020868271"]}).status_code == 504
