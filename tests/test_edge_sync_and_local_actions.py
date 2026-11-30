from __future__ import annotations

import json
import threading

import pytest

from edge_processor import EdgeRuntime, create_app
from mock_backend import create_mock_app, utc_now_iso
from sync_client import BackendClient, build_ingest_payload


class FakeRedis:
    """Implementación mínima en memoria de las operaciones Redis usadas por EdgeRuntime."""

    def __init__(self) -> None:
        self._kv: dict[str, str] = {}
        self._lists: dict[str, list[str]] = {}
        self._sets: dict[str, set[str]] = {}
        self._lock = threading.Lock()

    def ping(self) -> bool:
        return True

    def get(self, key: str):
        with self._lock:
            return self._kv.get(key)

    def set(self, key: str, value: str) -> bool:
        with self._lock:
            self._kv[key] = value
            return True

    def lpush(self, key: str, value: str) -> int:
        with self._lock:
            lst = self._lists.setdefault(key, [])
            lst.insert(0, value)
            return len(lst)

    def rpush(self, key: str, value: str) -> int:
        with self._lock:
            lst = self._lists.setdefault(key, [])
            lst.append(value)
            return len(lst)

    def lpop(self, key: str):
        with self._lock:
            lst = self._lists.get(key, [])
            return lst.pop(0) if lst else None

    def rpop(self, key: str):
        with self._lock:
            lst = self._lists.get(key, [])
            return lst.pop() if lst else None

    def lrange(self, key: str, start: int, end: int) -> list[str]:
        with self._lock:
            lst = self._lists.get(key, [])
            if end == -1:
                return list(lst[start:])
            return list(lst[start : end + 1])

    def llen(self, key: str) -> int:
        with self._lock:
            return len(self._lists.get(key, []))

    def sadd(self, key: str, value: str) -> int:
        with self._lock:
            s = self._sets.setdefault(key, set())
            before = len(s)
            s.add(value)
            return len(s) - before

    def sismember(self, key: str, value: str) -> bool:
        with self._lock:
            return value in self._sets.get(key, set())


class FlaskClientSession:
    """Adapta flask.testing.FlaskClient a la interfaz de requests."""

    def __init__(self, test_client) -> None:
        self.tc = test_client

    @staticmethod
    def _path_from_url(url: str) -> str:
        if "://" in url:
            return "/" + url.split("://", 1)[1].split("/", 1)[1]
        return url

    def post(self, url: str, data=None, headers=None, timeout=5):
        resp = self.tc.post(self._path_from_url(url), data=data, headers=headers)
        return _TestClientResponse(resp)

    def get(self, url: str, headers=None, timeout=5):
        resp = self.tc.get(self._path_from_url(url), headers=headers)
        return _TestClientResponse(resp)


class _TestClientResponse:
    def __init__(self, resp) -> None:
        self.status_code = resp.status_code
        self._resp = resp

    def json(self):
        return self._resp.get_json()


@pytest.fixture()
def env():
    mock_app = create_mock_app()
    mock_app.config["TESTING"] = True
    mock_tc = mock_app.test_client()

    fake_redis = FakeRedis()
    backend = BackendClient(
        api_base_url="http://mock",
        api_ingest_url="http://mock/api/v1/telemetry/manual-ingest",
        farm_id="1",
        farm_token="dev-farm-token-1234",
        session=FlaskClientSession(mock_tc),
    )
    runtime = EdgeRuntime(redis_client=fake_redis, backend_client=backend)
    edge_app = create_app(runtime)
    edge_app.config["TESTING"] = True
    return runtime, edge_app.test_client(), mock_tc


def test_build_ingest_payload_omits_missing_sensors_and_adds_measured_at():
    payload = build_ingest_payload({"deviceId": "YAKU-EDGE-001", "ph": 7.1})
    assert payload["deviceId"] == "YAKU-EDGE-001"
    assert payload["ph"] == 7.1
    assert "temperature" not in payload
    assert "turbidity" not in payload
    assert payload["measuredAt"].endswith("Z")
    assert payload["ica"] == 100.0


def test_sync_discards_permanent_4xx_and_pauses_on_401(env):
    runtime, edge_tc, mock_tc = env

    # 400 Bad Request (sin deviceId) debe descartarse definitivamente
    runtime.redis.lpush(runtime.redis_queue, json.dumps({"ph": 7.2}))
    status, _ = runtime.sync_once()
    assert status == "discarded"
    assert runtime.discarded_count == 1
    assert runtime.redis.llen(runtime.redis_queue) == 0

    # 401/403 (token incorrecto) debe reencolar sin perder datos y pausar auth
    runtime.backend.farm_token = "wrong-token"
    runtime.redis.lpush(runtime.redis_queue, json.dumps({"deviceId": "YAKU-EDGE-001", "ph": 7.2}))
    status_auth, _ = runtime.sync_once()
    assert status_auth == "auth_error"
    assert runtime.auth_paused is True
    assert runtime.redis.llen(runtime.redis_queue) == 1

    # Al corregir el token, drena exitosamente hacia el mock
    runtime.backend.farm_token = "dev-farm-token-1234"
    status_ok, _ = runtime.sync_once()
    assert status_ok == "success"
    assert runtime.auth_paused is False
    assert runtime.redis.llen(runtime.redis_queue) == 0
    assert mock_tc.get("/mock/state").get_json()["telemetryCount"] == 1


def test_offline_queue_survives_and_flushes_on_reconnect(env):
    runtime, edge_tc, mock_tc = env

    edge_tc.post("/debug/offline", json={"offline": True})
    edge_tc.post("/ingest", json={"deviceId": "YAKU-EDGE-001", "ph": 7.2, "temperature": 14.0, "turbidity": 3.0})
    edge_tc.post("/ingest", json={"deviceId": "YAKU-EDGE-001", "ph": 7.1, "temperature": 14.2, "turbidity": 3.1})

    status_off, _ = runtime.sync_once()
    assert status_off == "offline"
    assert edge_tc.get("/queue").get_json()["count"] == 2

    edge_tc.post("/debug/offline", json={"offline": False})
    assert runtime.sync_once()[0] == "success"
    assert runtime.sync_once()[0] == "success"
    assert edge_tc.get("/queue").get_json()["count"] == 0
    assert mock_tc.get("/mock/state").get_json()["telemetryCount"] == 2


def test_config_polling_persists_in_redis_and_drives_local_reaction(env):
    runtime, edge_tc, mock_tc = env

    assert runtime.poll_config_once() is True
    # Actualizar umbral en el mock: maxPh baja a 7.4
    mock_tc.put("/mock/config", json={"farmId": 1, "pondId": 1, "thresholds": {"maxPh": 7.4}})
    assert runtime.poll_config_once() is True

    # Ahora pH 7.6 queda fuera de rango local -> activa PUMP1_ON incluso offline
    edge_tc.post("/debug/offline", json={"offline": True})
    resp = edge_tc.post("/ingest", json={"deviceId": "YAKU-EDGE-001", "ph": 7.6, "temperature": 14.0, "turbidity": 4.0})
    body = resp.get_json()
    assert body["localPumps"]["1"] is True
    assert any(c["command"] == "PUMP1_ON" and c["source"] == "local_threshold" for c in body["commands"])

    # Si cae el backend al consultar config, Redis conserva la versión anterior
    runtime.simulated_offline = False
    runtime.backend.api_base_url = "http://127.0.0.1:9"  # puerto muerto simulando fallo en requests si fuera red real
    cached = runtime.get_cached_config()
    assert cached["ponds"][0]["thresholds"]["maxPh"] == 7.4


def test_isolated_spike_filtered_and_does_not_trigger_local_pump(env):
    runtime, edge_tc, _ = env
    # Dos lecturas estables seguidas de un pico aislado
    edge_tc.post("/ingest", json={"deviceId": "YAKU-EDGE-001", "ph": 7.2, "temperature": 14.0, "turbidity": 3.0})
    edge_tc.post("/ingest", json={"deviceId": "YAKU-EDGE-001", "ph": 7.1, "temperature": 14.1, "turbidity": 3.2})
    resp = edge_tc.post("/ingest", json={"deviceId": "YAKU-EDGE-001", "ph": 11.5, "temperature": 38.0, "turbidity": 50.0})
    body = resp.get_json()
    assert body["filtered"]["ph"] == 7.2
    assert body["localPumps"]["1"] is False
    assert body["localPumps"]["2"] is False


def test_commands_polling_skips_expired_deduplicates_and_acks(env):
    runtime, edge_tc, mock_tc = env

    mock_tc.post("/mock/commands", json={"farmId": 1, "deviceId": "YAKU-EDGE-001", "command": "PUMP2_ON", "commandId": "c-valid"})
    mock_tc.post(
        "/mock/commands",
        json={"farmId": 1, "deviceId": "YAKU-EDGE-001", "command": "PUMP1_ON", "commandId": "c-expired", "expiresAt": utc_now_iso(-60)},
    )

    assert runtime.poll_commands_once() == 1
    # Segundo polling antes de ejecutar no duplica la misma orden en la cola pendiente
    assert runtime.poll_commands_once() == 0

    resp = edge_tc.post("/ingest", json={"deviceId": "YAKU-EDGE-001", "ph": 7.2, "temperature": 14.0, "turbidity": 3.0})
    cmds = resp.get_json()["commands"]
    assert len(cmds) == 1
    assert cmds[0]["commandId"] == "c-valid"
    assert cmds[0]["command"] == "PUMP2_ON"

    state = mock_tc.get("/mock/state").get_json()
    c_valid = next(c for c in state["commands"] if c["commandId"] == "c-valid")
    assert c_valid["status"] == "EXECUTED"


def test_unknown_command_is_acked_as_failed_and_not_forwarded(env):
    runtime, edge_tc, mock_tc = env

    mock_tc.post("/mock/commands", json={"farmId": 1, "deviceId": "YAKU-EDGE-001", "command": "INVALID_CMD", "commandId": "c-bad"})
    assert runtime.poll_commands_once() == 1

    resp = edge_tc.post("/ingest", json={"deviceId": "YAKU-EDGE-001", "ph": 7.2, "temperature": 14.0, "turbidity": 3.0})
    assert resp.get_json()["commands"] == []

    state = mock_tc.get("/mock/state").get_json()
    c_bad = next(c for c in state["commands"] if c["commandId"] == "c-bad")
    assert c_bad["status"] == "FAILED"
    assert runtime.poll_commands_once() == 0


def test_auth_paused_clears_when_config_or_commands_succeed(env):
    runtime, _, _ = env
    runtime.auth_paused = True
    runtime.auth_error = "HTTP 401"
    assert runtime.poll_config_once() is True
    assert runtime.auth_paused is False
    assert runtime.auth_error is None

    runtime.auth_paused = True
    runtime.auth_error = "HTTP 403"
    assert runtime.poll_commands_once() == 0
    assert runtime.auth_paused is False
    assert runtime.auth_error is None
