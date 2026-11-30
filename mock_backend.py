from __future__ import annotations

import os
import threading
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from dotenv import load_dotenv
from flask import Flask, jsonify, request

from signing import verify_get, verify_post

load_dotenv()

DEFAULT_THRESHOLDS = {
    "minPh": 6.5,
    "maxPh": 8.0,
    "minTemperature": 10.0,
    "maxTemperature": 18.0,
    "minTurbidity": 0.0,
    "maxTurbidity": 25.0,
    "minIca": 40.0,
}


def utc_now_iso(offset_seconds: int = 0) -> str:
    dt = datetime.now(timezone.utc) + timedelta(seconds=offset_seconds)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso_utc(raw: str | None) -> datetime | None:
    if not raw or not isinstance(raw, str):
        return None
    try:
        normalized = raw.strip()
        if normalized.endswith("Z"):
            normalized = normalized[:-1] + "+00:00"
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def _default_farms() -> dict[int, dict[str, Any]]:
    farm_id = int(os.getenv("FARM_ID", "1"))
    farm_token = os.getenv("FARM_TOKEN", "dev-farm-token-1234").strip()
    primary_device = os.getenv("DEVICE_ID", "YAKU-EDGE-001").strip()
    secondary_device = os.getenv("SECONDARY_DEVICE_ID", "YAKU-EDGE-002").strip()

    pond1_devices = [primary_device]
    if "YAKU-001" not in pond1_devices:
        pond1_devices.append("YAKU-001")

    return {
        farm_id: {
            "farmId": farm_id,
            "farmToken": farm_token,
            "configVersion": "1",
            "ponds": [
                {
                    "pondId": 1,
                    "species": "TRUCHA",
                    "deviceIds": pond1_devices,
                    "thresholds": dict(DEFAULT_THRESHOLDS),
                    "lastCareAt": None,
                },
                {
                    "pondId": 2,
                    "species": "TRUCHA",
                    "deviceIds": [secondary_device],
                    "thresholds": dict(DEFAULT_THRESHOLDS),
                    "lastCareAt": None,
                },
            ],
        },
        2: {
            "farmId": 2,
            "farmToken": os.getenv("FARM2_TOKEN", "dev-farm2-token-5678").strip(),
            "configVersion": "1",
            "ponds": [
                {
                    "pondId": 201,
                    "species": "TRUCHA",
                    "deviceIds": ["YAKU-F2-001"],
                    "thresholds": dict(DEFAULT_THRESHOLDS),
                    "lastCareAt": None,
                }
            ],
        },
    }


def create_mock_app(
    farms: dict[int, dict[str, Any]] | None = None,
    strict_devices: bool = False,
) -> Flask:
    """Crea la app Flask del backend simulado según el contrato Edge <-> Backend v1."""
    app = Flask(__name__)
    lock = threading.Lock()
    farm_store: dict[int, dict[str, Any]] = farms if farms is not None else _default_farms()
    telemetry_log: list[dict[str, Any]] = []
    forecasts_by_id: dict[str, dict[str, Any]] = {}
    commands_by_id: dict[str, dict[str, Any]] = {}
    fault_state: dict[str, Any] = {"ingestStatusCode": None}

    def _authenticate(is_get: bool) -> tuple[int | None, tuple[Any, int] | None]:
        raw_farm_id = request.headers.get("X-Farm-Id", "").strip()
        signature = request.headers.get("X-Signature", "").strip()
        if not raw_farm_id or not raw_farm_id.isdigit():
            return None, (jsonify({"error": "Invalid or missing X-Farm-Id"}), 401)

        farm_id = int(raw_farm_id)
        farm = farm_store.get(farm_id)
        if not farm:
            return None, (jsonify({"error": "Unknown farm"}), 403)

        key = farm["farmToken"]
        if is_get:
            ts = request.headers.get("X-Timestamp", "").strip()
            ok, reason = verify_get(request.path, ts, signature, key)
            if not ok:
                return None, (jsonify({"error": reason}), 401)
        else:
            body_text = request.get_data(as_text=True)
            if not verify_post(body_text, signature, key):
                return None, (jsonify({"error": "Invalid X-Signature"}), 401)

        return farm_id, None

    def _farm_devices(farm: dict[str, Any]) -> set[str]:
        devices: set[str] = set()
        for pond in farm.get("ponds", []):
            for dev_id in pond.get("deviceIds", []):
                devices.add(dev_id)
        return devices

    @app.get("/health")
    def health():
        return jsonify({"status": "ok", "service": "mock-backend"}), 200

    @app.post("/api/v1/telemetry/manual-ingest")
    def manual_ingest():
        with lock:
            forced_code = fault_state.get("ingestStatusCode")
            if forced_code is not None:
                return jsonify({"error": f"Simulated backend fault {forced_code}"}), int(forced_code)

            farm_id, err = _authenticate(is_get=False)
            if err:
                return err

            payload = request.get_json(silent=True)
            if not isinstance(payload, dict) or not str(payload.get("deviceId") or "").strip():
                return jsonify({"error": "deviceId is required"}), 400

            device_id = str(payload["deviceId"]).strip()
            if strict_devices and device_id not in _farm_devices(farm_store[farm_id]):
                return jsonify({"error": f"Device {device_id} not found in farm {farm_id}"}), 404

            record = {
                "farmId": farm_id,
                "receivedAt": utc_now_iso(),
                **payload,
            }
            telemetry_log.append(record)
            return jsonify({"status": "ingested", "farmId": farm_id, "deviceId": device_id}), 201

    @app.get("/api/v1/edge/config")
    def get_edge_config():
        with lock:
            farm_id, err = _authenticate(is_get=True)
            if err:
                return err
            farm = farm_store[farm_id]
            return (
                jsonify(
                    {
                        "farmId": farm["farmId"],
                        "configVersion": str(farm["configVersion"]),
                        "ponds": farm["ponds"],
                    }
                ),
                200,
            )

    @app.get("/api/v1/edge/commands")
    def get_edge_commands():
        with lock:
            farm_id, err = _authenticate(is_get=True)
            if err:
                return err

            now = datetime.now(timezone.utc)
            pending = []
            for cmd in commands_by_id.values():
                if cmd["farmId"] != farm_id or cmd["status"] != "PENDING":
                    continue
                exp = parse_iso_utc(cmd.get("expiresAt"))
                if exp is not None and exp <= now:
                    cmd["status"] = "EXPIRED"
                    continue
                pending.append(
                    {
                        "commandId": cmd["commandId"],
                        "deviceId": cmd["deviceId"],
                        "command": cmd["command"],
                        "expiresAt": cmd["expiresAt"],
                    }
                )
            return jsonify({"commands": pending}), 200

    @app.post("/api/v1/edge/commands/<command_id>/ack")
    def ack_edge_command(command_id: str):
        with lock:
            farm_id, err = _authenticate(is_get=False)
            if err:
                return err

            cmd = commands_by_id.get(command_id)
            if not cmd or cmd["farmId"] != farm_id:
                return jsonify({"error": "Command not found"}), 404

            payload = request.get_json(silent=True)
            if not isinstance(payload, dict) or payload.get("status") not in ("EXECUTED", "FAILED"):
                return jsonify({"error": "status must be EXECUTED or FAILED"}), 400

            cmd["status"] = payload["status"]
            cmd["executedAt"] = payload.get("executedAt") or utc_now_iso()
            return jsonify({"commandId": command_id, "status": cmd["status"]}), 200

    @app.post("/api/v1/edge/forecasts")
    def post_edge_forecast():
        with lock:
            farm_id, err = _authenticate(is_get=False)
            if err:
                return err

            payload = request.get_json(silent=True)
            required = ("forecastId", "pondId", "deviceId", "measuredAt", "observedPh", "predictedPh", "preventive", "modelVersion")
            if not isinstance(payload, dict) or any(k not in payload for k in required):
                return jsonify({"error": "Missing required forecast fields"}), 400

            forecast_id = str(payload["forecastId"])
            if forecast_id in forecasts_by_id:
                return jsonify({"status": "duplicate_ignored", "forecastId": forecast_id}), 200

            record = {"farmId": farm_id, "receivedAt": utc_now_iso(), **payload}
            forecasts_by_id[forecast_id] = record
            return jsonify({"status": "recorded", "forecastId": forecast_id}), 201

    # ---- Endpoints de control del mock (para pruebas y panel sin HMAC) ----
    @app.get("/mock/state")
    def mock_state():
        with lock:
            return (
                jsonify(
                    {
                        "farms": {
                            str(fid): {
                                "farmId": f["farmId"],
                                "configVersion": f["configVersion"],
                                "ponds": f["ponds"],
                            }
                            for fid, f in farm_store.items()
                        },
                        "telemetryCount": len(telemetry_log),
                        "telemetry": telemetry_log[-25:],
                        "forecasts": list(forecasts_by_id.values())[-25:],
                        "commands": list(commands_by_id.values()),
                        "fault": dict(fault_state),
                    }
                ),
                200,
            )

    @app.put("/mock/config")
    def mock_update_config():
        with lock:
            payload = request.get_json(silent=True) or {}
            farm_id = int(payload.get("farmId", 1))
            pond_id = int(payload.get("pondId", 1))
            farm = farm_store.get(farm_id)
            if not farm:
                return jsonify({"error": "Farm not found"}), 404

            target_pond = next((p for p in farm["ponds"] if p["pondId"] == pond_id), None)
            if not target_pond:
                return jsonify({"error": "Pond not found"}), 404

            if isinstance(payload.get("thresholds"), dict):
                target_pond["thresholds"].update(payload["thresholds"])
            if "lastCareAt" in payload:
                target_pond["lastCareAt"] = payload["lastCareAt"]

            farm["configVersion"] = str(int(farm["configVersion"]) + 1)
            return jsonify({"farmId": farm_id, "configVersion": farm["configVersion"], "pond": target_pond}), 200

    @app.post("/mock/commands")
    def mock_create_command():
        with lock:
            payload = request.get_json(silent=True) or {}
            farm_id = int(payload.get("farmId", 1))
            device_id = str(payload.get("deviceId") or "YAKU-EDGE-001").strip()
            command = str(payload.get("command") or "PUMP1_ON").strip()
            ttl_seconds = int(payload.get("ttlSeconds", 120))
            command_id = str(payload.get("commandId") or f"c-{uuid.uuid4().hex[:8]}")
            expires_at = payload.get("expiresAt") or utc_now_iso(ttl_seconds)

            cmd = {
                "commandId": command_id,
                "farmId": farm_id,
                "deviceId": device_id,
                "command": command,
                "expiresAt": expires_at,
                "status": "PENDING",
                "executedAt": None,
            }
            commands_by_id[command_id] = cmd
            return jsonify(cmd), 201

    @app.post("/mock/fault")
    def mock_set_fault():
        with lock:
            payload = request.get_json(silent=True) or {}
            status_code = payload.get("statusCode")
            fault_state["ingestStatusCode"] = int(status_code) if status_code is not None else None
            return jsonify(fault_state), 200

    return app


if __name__ == "__main__":
    port = int(os.getenv("MOCK_BACKEND_PORT", "8080"))
    app = create_mock_app()
    print(f"[MOCK-BACKEND] Escuchando en http://0.0.0.0:{port}")
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
