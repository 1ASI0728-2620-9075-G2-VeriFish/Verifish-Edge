from __future__ import annotations

import json

import pytest
import requests

from edge_processor import EdgeRuntime, PairingError, create_app, parse_pairing_code
from sync_client import BackendClient


class TinyRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.lists: dict[str, list[str]] = {}

    def get(self, key):
        return self.kv.get(key)

    def set(self, key, value):
        self.kv[key] = value
        return True

    def delete(self, key):
        self.kv.pop(key, None)

    def llen(self, key):
        return len(self.lists.get(key, []))

    def rpop(self, key):
        lst = self.lists.get(key, [])
        return lst.pop() if lst else None

    def lpop(self, key):
        lst = self.lists.get(key, [])
        return lst.pop(0) if lst else None


class FakeResponse:
    def __init__(self, status: int, body: dict | None = None) -> None:
        self.status_code = status
        self._body = body or {}

    def json(self):
        return self._body


def make_runtime(farm_id: str = "", token: str = "") -> EdgeRuntime:
    backend = BackendClient("http://edge-mock-backend:8080", "http://edge-mock-backend:8080/x", farm_id, token)
    return EdgeRuntime(redis_client=TinyRedis(), backend_client=backend)


def test_parse_pairing_code_ok_and_errors():
    assert parse_pairing_code(" 15:abc-123 ") == ("15", "abc-123")
    for bad in ("", "sin-separador", "x:abc", "15:"):
        with pytest.raises(PairingError):
            parse_pairing_code(bad)


def test_unpaired_runtime_does_not_send_or_poll():
    rt = make_runtime()
    assert not rt.is_paired()
    assert rt.sync_once()[0] == "offline"
    assert rt.poll_config_once() is False
    assert rt.poll_commands_once() == 0


def test_pair_success_switches_farm_and_persists(monkeypatch):
    calls = []

    def fake_get(url, headers=None, timeout=None):
        calls.append((url, headers))
        return FakeResponse(200, {"farmId": 15, "ponds": []})

    monkeypatch.setattr(requests, "get", fake_get)
    rt = make_runtime("1", "dev-token")
    info = rt.pair("15:real-token", "https://example.test")
    assert info["paired"] and info["farmId"] == "15" and info["mode"] == "cloud"
    assert rt.backend.farm_token == "real-token"
    assert rt.backend.api_ingest_url == "https://example.test/api/v1/telemetry/manual-ingest"
    assert json.loads(rt.redis.get("edge:pairing"))["farmId"] == "15"
    assert calls[0][1]["X-Farm-Id"] == "15"

    # tras un reinicio se restaura desde Redis
    rt2 = make_runtime()
    rt2.redis = rt.redis
    assert rt2.restore_pairing() is True
    assert rt2.backend.farm_id == "15"


def test_pair_rejected_keeps_previous_credentials(monkeypatch):
    monkeypatch.setattr(requests, "get", lambda *a, **k: FakeResponse(401))
    rt = make_runtime("1", "dev-token")
    with pytest.raises(PairingError):
        rt.pair("15:wrong", "https://example.test")
    assert rt.backend.farm_id == "1" and rt.backend.farm_token == "dev-token"
    assert rt.redis.get("edge:pairing") is None


def test_pair_without_network_reports_clear_error(monkeypatch):
    def boom(*a, **k):
        raise requests.exceptions.ConnectionError("sin red")

    monkeypatch.setattr(requests, "get", boom)
    with pytest.raises(PairingError, match="conexión"):
        make_runtime().pair("15:abc", "https://example.test")


def test_pairing_http_endpoints(monkeypatch):
    monkeypatch.setattr(requests, "get", lambda *a, **k: FakeResponse(200, {"ponds": []}))
    rt = make_runtime()
    client = create_app(rt).test_client()
    assert client.get("/pairing").get_json()["paired"] is False
    assert client.post("/pairing", json={"code": "basura"}).status_code == 400
    ok = client.post("/pairing", json={"code": "7:tok", "apiBaseUrl": "https://example.test"})
    assert ok.status_code == 200 and ok.get_json()["farmId"] == "7"
    assert client.delete("/pairing").get_json()["paired"] is False
