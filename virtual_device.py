from __future__ import annotations

import os
import random
import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any

import requests
from dotenv import load_dotenv
from flask import Flask, jsonify, render_template, request

load_dotenv()

SCENARIOS = (
    "stable",
    "ph_drop",
    "ph_rise",
    "isolated_spike",
    "out_of_range",
    "missing_sensor",
    "offline",
)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class VirtualDevice:
    """Representa un nodo de sensores y bombas virtuales que envía lecturas por HTTP al Edge."""

    def __init__(
        self,
        device_id: str,
        pond_id: int = 1,
        ph: float = 7.2,
        temperature: float = 14.0,
        turbidity: float = 3.5,
        noise: float = 0.03,
        interval_seconds: float = 5.0,
        scenario: str = "stable",
        rng: random.Random | None = None,
    ) -> None:
        self.device_id = device_id
        self.pond_id = int(pond_id)
        self.ph = float(ph)
        self.temperature = float(temperature)
        self.turbidity = float(turbidity)
        self.noise = max(0.0, float(noise))
        self.interval_seconds = max(1.0, float(interval_seconds))
        self.scenario = scenario if scenario in SCENARIOS else "stable"
        self.paused = False
        self.pumps: dict[int, bool] = {1: False, 2: False}
        self.pump_sources: dict[int, str] = {1: "idle", 2: "idle"}
        self.history: deque[dict[str, Any]] = deque(maxlen=60)
        self.command_log: deque[dict[str, Any]] = deque(maxlen=25)
        self.last_edge_status: int | None = None
        self.last_edge_message: str = "Sin envíos aún"
        self.last_sent_at: str | None = None
        self.last_ica: float | None = None
        self._last_sent_monotonic: float = 0.0
        self._rng = rng or random.Random()
        self._lock = threading.Lock()

    def _noisy(self, value: float, scale: float = 1.0) -> float:
        if self.noise <= 0:
            return value
        return value + self._rng.uniform(-self.noise * scale, self.noise * scale)

    def next_payload(self) -> dict[str, Any]:
        """Genera el siguiente payload según el escenario activo y los controles del panel."""
        with self._lock:
            now_iso = utc_now_iso()
            scenario = self.scenario

            if scenario == "ph_drop":
                self.ph = round(max(5.5, self.ph - 0.015), 3)
                ph_val = round(self._noisy(self.ph, 0.5), 2)
                temp_val = round(self._noisy(self.temperature, 2.0), 2)
                turb_val = round(max(0.0, self._noisy(self.turbidity, 4.0)), 2)
            elif scenario == "ph_rise":
                self.ph = round(min(9.2, self.ph + 0.015), 3)
                ph_val = round(self._noisy(self.ph, 0.5), 2)
                temp_val = round(self._noisy(self.temperature, 2.0), 2)
                turb_val = round(max(0.0, self._noisy(self.turbidity, 4.0)), 2)
            elif scenario == "isolated_spike":
                ph_val = 11.2
                temp_val = 36.0
                turb_val = 45.0
                self.scenario = "stable"
            elif scenario == "out_of_range":
                self.ph = 5.9
                self.temperature = 21.5
                self.turbidity = 31.0
                ph_val = round(self._noisy(self.ph, 0.5), 2)
                temp_val = round(self._noisy(self.temperature, 2.0), 2)
                turb_val = round(max(0.0, self._noisy(self.turbidity, 4.0)), 2)
            elif scenario == "missing_sensor":
                ph_val = round(self._noisy(self.ph, 0.5), 2)
                payload = {
                    "deviceId": self.device_id,
                    "pondId": self.pond_id,
                    "ph": ph_val,
                    "measuredAt": now_iso,
                }
                self.history.append({"measuredAt": now_iso, "ph": ph_val, "temperature": None, "turbidity": None, "scenario": scenario})
                return payload
            else:
                ph_val = round(self._noisy(self.ph, 0.5), 2)
                temp_val = round(self._noisy(self.temperature, 2.0), 2)
                turb_val = round(max(0.0, self._noisy(self.turbidity, 4.0)), 2)

            payload = {
                "deviceId": self.device_id,
                "pondId": self.pond_id,
                "ph": ph_val,
                "temperature": temp_val,
                "turbidity": turb_val,
                "measuredAt": now_iso,
            }
            self.history.append(
                {
                    "measuredAt": now_iso,
                    "ph": ph_val,
                    "temperature": temp_val,
                    "turbidity": turb_val,
                    "scenario": scenario,
                }
            )
            return payload

    def apply_command(self, command: str, source: str = "edge", log_if_unchanged: bool = True) -> bool:
        """Ejecuta comandos PUMP1_ON/OFF y PUMP2_ON/OFF sobre las bombas simuladas."""
        cmd = (command or "").strip().upper()
        with self._lock:
            changed = False
            recognized = False
            if cmd == "PUMP1_ON":
                recognized = True
                changed = self.pumps[1] is not True
                self.pumps[1] = True
                self.pump_sources[1] = source
            elif cmd == "PUMP1_OFF":
                recognized = True
                changed = self.pumps[1] is not False
                self.pumps[1] = False
                self.pump_sources[1] = source
            elif cmd == "PUMP2_ON":
                recognized = True
                changed = self.pumps[2] is not True
                self.pumps[2] = True
                self.pump_sources[2] = source
            elif cmd == "PUMP2_OFF":
                recognized = True
                changed = self.pumps[2] is not False
                self.pumps[2] = False
                self.pump_sources[2] = source

            if cmd and (log_if_unchanged or changed):
                self.command_log.append({"at": utc_now_iso(), "command": cmd, "source": source, "applied": recognized})
            return recognized

    def process_edge_response(self, status_code: int, text: str, json_body: dict[str, Any] | None = None) -> None:
        """Procesa respuesta JSON moderna o legacy CFG:maxTemp,maxTurb[,CMD] del Edge."""
        with self._lock:
            self.last_edge_status = status_code
            self.last_sent_at = utc_now_iso()

        if isinstance(json_body, dict):
            with self._lock:
                self.last_ica = json_body.get("ica")
                self.last_edge_message = json_body.get("message") or json_body.get("status") or f"HTTP {status_code}"

            commanded_pumps: set[int] = set()
            for cmd_item in json_body.get("commands", []) or []:
                if isinstance(cmd_item, dict):
                    raw_cmd = str(cmd_item.get("command", ""))
                    src = str(cmd_item.get("source", "remote"))
                elif isinstance(cmd_item, str):
                    raw_cmd = cmd_item
                    src = "remote"
                else:
                    continue
                upper_cmd = raw_cmd.strip().upper()
                if upper_cmd.startswith("PUMP1_"):
                    commanded_pumps.add(1)
                elif upper_cmd.startswith("PUMP2_"):
                    commanded_pumps.add(2)
                self.apply_command(raw_cmd, source=src)

            local_pumps = json_body.get("localPumps")
            if isinstance(local_pumps, dict):
                for pump_key, active in local_pumps.items():
                    if str(pump_key) not in ("1", "2"):
                        continue
                    num = int(pump_key)
                    if num in commanded_pumps:
                        continue
                    if active:
                        self.apply_command(f"PUMP{num}_ON", source="local_threshold", log_if_unchanged=False)
                    elif self.pump_sources.get(num) == "local_threshold":
                        self.apply_command(f"PUMP{num}_OFF", source="local_threshold", log_if_unchanged=False)
            return

        stripped = (text or "").strip()
        with self._lock:
            self.last_edge_message = stripped[:160] or f"HTTP {status_code}"
        if stripped.startswith("CFG:"):
            parts = stripped[4:].split(",")
            if len(parts) > 2 and parts[2].strip():
                self.apply_command(parts[2].strip(), source="legacy_cfg")

    def maintenance(self) -> None:
        """Restablece el agua del estanque a condiciones óptimas y apaga bombas locales."""
        with self._lock:
            self.ph = 7.2
            self.temperature = 14.0
            self.turbidity = 3.5
            self.scenario = "stable"
            self.pumps = {1: False, 2: False}
            self.pump_sources = {1: "maintenance", 2: "maintenance"}

    def update_settings(self, data: dict[str, Any]) -> None:
        with self._lock:
            if "ph" in data and data["ph"] is not None:
                self.ph = float(data["ph"])
            if "temperature" in data and data["temperature"] is not None:
                self.temperature = float(data["temperature"])
            if "turbidity" in data and data["turbidity"] is not None:
                self.turbidity = float(data["turbidity"])
            if "noise" in data and data["noise"] is not None:
                self.noise = max(0.0, float(data["noise"]))
            if "intervalSeconds" in data and data["intervalSeconds"] is not None:
                self.interval_seconds = max(1.0, float(data["intervalSeconds"]))
            if "paused" in data:
                self.paused = bool(data["paused"])
            if "scenario" in data and data["scenario"] in SCENARIOS:
                self.scenario = str(data["scenario"])
                if self.scenario == "ph_drop" and self.ph < 6.8:
                    self.ph = 7.2
                elif self.scenario == "ph_rise" and self.ph > 7.7:
                    self.ph = 7.2

    def to_dict(self) -> dict[str, Any]:
        with self._lock:
            return {
                "deviceId": self.device_id,
                "pondId": self.pond_id,
                "ph": round(self.ph, 2),
                "temperature": round(self.temperature, 2),
                "turbidity": round(self.turbidity, 2),
                "noise": self.noise,
                "intervalSeconds": self.interval_seconds,
                "scenario": self.scenario,
                "paused": self.paused,
                "pumps": {str(k): v for k, v in self.pumps.items()},
                "pumpSources": {str(k): v for k, v in self.pump_sources.items()},
                "lastEdgeStatus": self.last_edge_status,
                "lastEdgeMessage": self.last_edge_message,
                "lastSentAt": self.last_sent_at,
                "lastIca": self.last_ica,
                "history": list(self.history),
                "commandLog": list(self.command_log),
            }


class VirtualDeviceManager:
    """Administra dispositivos virtuales, envío HTTP hacia el Edge y consulta de estado."""

    def __init__(
        self,
        edge_url: str | None = None,
        mock_backend_url: str | None = None,
        devices: list[VirtualDevice] | None = None,
    ) -> None:
        self.edge_url = (edge_url or os.getenv("EDGE_URL", "http://localhost:5000/ingest")).rstrip("/")
        self.edge_base_url = self.edge_url[:-7] if self.edge_url.endswith("/ingest") else self.edge_url.rsplit("/", 1)[0]
        self.mock_backend_url = (mock_backend_url if mock_backend_url is not None else os.getenv("MOCK_BACKEND_URL", "")).rstrip("/")
        self.farm_id = int(os.getenv("FARM_ID", "1"))
        self.offline = False
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

        if devices is None:
            primary = os.getenv("DEVICE_ID", "YAKU-EDGE-001").strip()
            secondary = os.getenv("SECONDARY_DEVICE_ID", "YAKU-EDGE-002").strip()
            devices = [VirtualDevice(primary, pond_id=1)]
            if secondary and secondary != primary:
                devices.append(VirtualDevice(secondary, pond_id=2))

        self.devices: dict[str, VirtualDevice] = {d.device_id: d for d in devices}

    def get_device(self, device_id: str) -> VirtualDevice | None:
        with self._lock:
            return self.devices.get(device_id)

    def add_device(self, device_id: str, pond_id: int = 1) -> VirtualDevice:
        clean_id = device_id.strip()
        if not clean_id:
            raise ValueError("deviceId requerido")
        with self._lock:
            if clean_id not in self.devices:
                self.devices[clean_id] = VirtualDevice(clean_id, pond_id=pond_id)
            return self.devices[clean_id]

    def set_offline(self, offline: bool) -> dict[str, Any]:
        self.offline = bool(offline)
        if not self.offline:
            with self._lock:
                for dev in self.devices.values():
                    if dev.scenario == "offline":
                        dev.scenario = "stable"
        try:
            resp = requests.post(
                f"{self.edge_base_url}/debug/offline",
                json={"offline": self.offline},
                timeout=3,
            )
            return {"offline": self.offline, "edgeAck": resp.status_code}
        except requests.RequestException as exc:
            return {"offline": self.offline, "edgeAck": None, "warning": str(exc)}

    def send_once(self, device: VirtualDevice) -> dict[str, Any]:
        payload = device.next_payload()
        try:
            resp = requests.post(self.edge_url, json=payload, timeout=5)
            json_body = None
            try:
                json_body = resp.json()
            except ValueError:
                json_body = None
            device.process_edge_response(resp.status_code, resp.text, json_body)
            return {"ok": True, "statusCode": resp.status_code, "payload": payload, "response": json_body or resp.text}
        except requests.RequestException as exc:
            device.process_edge_response(0, f"Error contactando Edge: {exc}")
            return {"ok": False, "error": str(exc), "payload": payload}

    def fetch_edge_overview(self) -> dict[str, Any]:
        overview: dict[str, Any] = {"edgeReachable": False, "queueCount": None, "edgeStatus": None}
        try:
            st = requests.get(f"{self.edge_base_url}/status", timeout=2)
            if st.status_code == 200:
                overview["edgeReachable"] = True
                overview["edgeStatus"] = st.json()
                overview["queueCount"] = overview["edgeStatus"].get("queueCount")
                return overview
        except requests.RequestException:
            pass

        try:
            q = requests.get(f"{self.edge_base_url}/queue", timeout=2)
            if q.status_code == 200:
                overview["edgeReachable"] = True
                overview["queueCount"] = q.json().get("count")
        except requests.RequestException:
            pass
        return overview

    def trigger_maintenance(self, device: VirtualDevice, notify_mock: bool = False) -> dict[str, Any]:
        device.maintenance()
        if self.offline:
            self.set_offline(False)
        result: dict[str, Any] = {"device": device.to_dict(), "mockUpdated": False}
        if notify_mock and self.mock_backend_url:
            try:
                resp = requests.put(
                    f"{self.mock_backend_url}/mock/config",
                    json={"farmId": self.farm_id, "pondId": device.pond_id, "lastCareAt": utc_now_iso()},
                    timeout=3,
                )
                result["mockUpdated"] = resp.status_code == 200
            except requests.RequestException as exc:
                result["mockError"] = str(exc)
        return result

    def start_background_loop(self) -> None:
        if self._thread and self._thread.is_alive():
            return

        def _loop() -> None:
            while not self._stop_event.is_set():
                now = time.monotonic()
                with self._lock:
                    devs = list(self.devices.values())
                for dev in devs:
                    if dev.paused:
                        continue
                    if now - dev._last_sent_monotonic >= dev.interval_seconds:
                        dev._last_sent_monotonic = now
                        self.send_once(dev)
                self._stop_event.wait(0.5)

        self._thread = threading.Thread(target=_loop, daemon=True)
        self._thread.start()

    def stop_background_loop(self) -> None:
        self._stop_event.set()


def create_panel_app(manager: VirtualDeviceManager | None = None) -> Flask:
    app = Flask(__name__, template_folder="templates")
    mgr = manager or VirtualDeviceManager()
    app.extensions["device_manager"] = mgr

    @app.get("/")
    def index():
        return render_template("panel.html", scenarios=SCENARIOS, farm_id=mgr.farm_id)

    @app.get("/health")
    def health():
        return jsonify({"status": "ok", "service": "virtual-device-panel"}), 200

    @app.get("/api/state")
    def api_state():
        with mgr._lock:
            devices = [d.to_dict() for d in mgr.devices.values()]
        return (
            jsonify(
                {
                    "farmId": mgr.farm_id,
                    "edgeUrl": mgr.edge_url,
                    "offline": mgr.offline,
                    "scenarios": list(SCENARIOS),
                    "devices": devices,
                    "edge": mgr.fetch_edge_overview(),
                }
            ),
            200,
        )

    @app.post("/api/devices")
    def api_add_device():
        data = request.get_json(silent=True) or {}
        try:
            dev = mgr.add_device(str(data.get("deviceId", "")), int(data.get("pondId", 1)))
            return jsonify(dev.to_dict()), 201
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400

    @app.post("/api/devices/<device_id>/config")
    def api_update_device(device_id: str):
        dev = mgr.get_device(device_id)
        if not dev:
            return jsonify({"error": "Dispositivo no encontrado"}), 404
        data = request.get_json(silent=True) or {}
        prev_scenario = dev.scenario
        dev.update_settings(data)
        if dev.scenario == "offline" and not mgr.offline:
            mgr.set_offline(True)
        elif prev_scenario == "offline" and dev.scenario != "offline" and mgr.offline:
            mgr.set_offline(False)
        return jsonify(dev.to_dict()), 200

    @app.post("/api/devices/<device_id>/send")
    def api_send_now(device_id: str):
        dev = mgr.get_device(device_id)
        if not dev:
            return jsonify({"error": "Dispositivo no encontrado"}), 404
        return jsonify(mgr.send_once(dev)), 200

    @app.post("/api/devices/<device_id>/maintenance")
    def api_maintenance(device_id: str):
        dev = mgr.get_device(device_id)
        if not dev:
            return jsonify({"error": "Dispositivo no encontrado"}), 404
        data = request.get_json(silent=True) or {}
        notify_mock = bool(data.get("notifyMock", False))
        return jsonify(mgr.trigger_maintenance(dev, notify_mock=notify_mock)), 200

    @app.get("/api/pairing")
    def api_pairing_get():
        try:
            r = requests.get(f"{mgr.edge_base_url}/pairing", timeout=3)
            return jsonify(r.json()), r.status_code
        except requests.RequestException as exc:
            return jsonify({"paired": False, "error": f"Edge no responde: {str(exc)[:80]}"}), 502

    @app.post("/api/pairing")
    def api_pairing_set():
        try:
            r = requests.post(f"{mgr.edge_base_url}/pairing", json=request.get_json(silent=True) or {}, timeout=10)
            return jsonify(r.json()), r.status_code
        except requests.RequestException as exc:
            return jsonify({"error": f"Edge no responde: {str(exc)[:80]}"}), 502

    @app.delete("/api/pairing")
    def api_pairing_delete():
        try:
            r = requests.delete(f"{mgr.edge_base_url}/pairing", timeout=3)
            return jsonify(r.json()), r.status_code
        except requests.RequestException as exc:
            return jsonify({"error": f"Edge no responde: {str(exc)[:80]}"}), 502

    @app.post("/api/offline")
    def api_offline():
        data = request.get_json(silent=True) or {}
        return jsonify(mgr.set_offline(bool(data.get("offline", False)))), 200

    return app


if __name__ == "__main__":
    port = int(os.getenv("PANEL_PORT", "5001"))
    mgr = VirtualDeviceManager()
    mgr.start_background_loop()
    app = create_panel_app(mgr)
    print(f"[PANEL] Dispositivo virtual escuchando en http://0.0.0.0:{port} -> {mgr.edge_url}")
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
