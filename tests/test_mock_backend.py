from __future__ import annotations

import json
import time

import pytest

from mock_backend import create_mock_app, utc_now_iso
from signing import sign, sign_get


@pytest.fixture()
def client():
    app = create_mock_app()
    app.config["TESTING"] = True
    return app.test_client()


def _post_headers(body: str, farm_id: str = "1", token: str = "dev-farm-token-1234") -> dict:
    return {
        "Content-Type": "application/json",
        "X-Farm-Id": farm_id,
        "X-Signature": sign(body, token),
    }


def _get_headers(path: str, farm_id: str = "1", token: str = "dev-farm-token-1234", ts: int | None = None) -> dict:
    ts_val = int(time.time()) if ts is None else ts
    return {
        "X-Farm-Id": farm_id,
        "X-Timestamp": str(ts_val),
        "X-Signature": sign_get(path, ts_val, token),
    }


def test_health_endpoint(client):
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.get_json()["status"] == "ok"


def test_manual_ingest_accepts_valid_hmac_and_measured_at(client):
    body = json.dumps(
        {
            "deviceId": "YAKU-EDGE-001",
            "temperature": 14.2,
            "turbidity": 3.1,
            "ph": 7.2,
            "ica": 92.5,
            "measuredAt": "2026-11-30T15:00:05Z",
        },
        separators=(",", ":"),
    )
    resp = client.post("/api/v1/telemetry/manual-ingest", data=body, headers=_post_headers(body))
    assert resp.status_code == 201

    state = client.get("/mock/state").get_json()
    assert state["telemetryCount"] == 1
    assert state["telemetry"][0]["measuredAt"] == "2026-11-30T15:00:05Z"


def test_manual_ingest_rejects_bad_hmac_and_missing_device(client):
    body = json.dumps({"deviceId": "YAKU-EDGE-001"}, separators=(",", ":"))
    bad_resp = client.post(
        "/api/v1/telemetry/manual-ingest",
        data=body,
        headers=_post_headers(body, token="wrong-token"),
    )
    assert bad_resp.status_code == 401

    missing_dev = json.dumps({"ph": 7.0}, separators=(",", ":"))
    resp_400 = client.post(
        "/api/v1/telemetry/manual-ingest",
        data=missing_dev,
        headers=_post_headers(missing_dev),
    )
    assert resp_400.status_code == 400


def test_get_config_and_update_via_mock_control(client):
    path = "/api/v1/edge/config"
    resp = client.get(path, headers=_get_headers(path))
    assert resp.status_code == 200
    data = resp.get_json()
    assert data["farmId"] == 1
    assert data["configVersion"] == "1"
    assert data["ponds"][0]["thresholds"]["minPh"] == 6.5

    upd = client.put(
        "/mock/config",
        json={"farmId": 1, "pondId": 1, "thresholds": {"minPh": 6.8}, "lastCareAt": "2026-11-30T14:00:00Z"},
    )
    assert upd.status_code == 200

    resp2 = client.get(path, headers=_get_headers(path))
    data2 = resp2.get_json()
    assert data2["configVersion"] == "2"
    assert data2["ponds"][0]["thresholds"]["minPh"] == 6.8
    assert data2["ponds"][0]["lastCareAt"] == "2026-11-30T14:00:00Z"


def test_get_config_rejects_expired_timestamp(client):
    path = "/api/v1/edge/config"
    expired_ts = int(time.time()) - 400
    resp = client.get(path, headers=_get_headers(path, ts=expired_ts))
    assert resp.status_code == 401


def test_commands_lifecycle_and_ack(client):
    created = client.post(
        "/mock/commands",
        json={"farmId": 1, "deviceId": "YAKU-EDGE-001", "command": "PUMP1_ON", "commandId": "c-101"},
    )
    assert created.status_code == 201

    expired = client.post(
        "/mock/commands",
        json={
            "farmId": 1,
            "deviceId": "YAKU-EDGE-001",
            "command": "PUMP2_ON",
            "commandId": "c-old",
            "expiresAt": utc_now_iso(-60),
        },
    )
    assert expired.status_code == 201

    cmd_path = "/api/v1/edge/commands"
    resp = client.get(cmd_path, headers=_get_headers(cmd_path))
    assert resp.status_code == 200
    cmds = resp.get_json()["commands"]
    assert len(cmds) == 1
    assert cmds[0]["commandId"] == "c-101"

    ack_body = json.dumps({"status": "EXECUTED", "executedAt": utc_now_iso()}, separators=(",", ":"))
    ack_resp = client.post("/api/v1/edge/commands/c-101/ack", data=ack_body, headers=_post_headers(ack_body))
    assert ack_resp.status_code == 200

    resp_after = client.get(cmd_path, headers=_get_headers(cmd_path))
    assert resp_after.get_json()["commands"] == []


def test_forecasts_endpoint_deduplicates_by_forecast_id(client):
    payload = {
        "forecastId": "fc-uuid-1",
        "pondId": 1,
        "deviceId": "YAKU-EDGE-001",
        "measuredAt": "2026-11-30T15:00:05Z",
        "observedPh": 6.9,
        "predictedPh": 6.5,
        "targetAt": "2026-11-30T15:04:05Z",
        "limit": 6.5,
        "limitType": "MIN",
        "preventive": True,
        "modelVersion": "ph-lr-1",
    }
    body = json.dumps(payload, separators=(",", ":"))
    first = client.post("/api/v1/edge/forecasts", data=body, headers=_post_headers(body))
    assert first.status_code == 201

    second = client.post("/api/v1/edge/forecasts", data=body, headers=_post_headers(body))
    assert second.status_code == 200
    assert second.get_json()["status"] == "duplicate_ignored"

    state = client.get("/mock/state").get_json()
    assert len(state["forecasts"]) == 1


def test_fault_injection_on_ingest(client):
    client.post("/mock/fault", json={"statusCode": 500})
    body = json.dumps({"deviceId": "YAKU-EDGE-001"}, separators=(",", ":"))
    resp = client.post("/api/v1/telemetry/manual-ingest", data=body, headers=_post_headers(body))
    assert resp.status_code == 500

    client.post("/mock/fault", json={"statusCode": None})
    resp2 = client.post("/api/v1/telemetry/manual-ingest", data=body, headers=_post_headers(body))
    assert resp2.status_code == 201
