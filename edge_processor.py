from __future__ import annotations

import json
import os
import sys
import threading
import time
from typing import Any

import paho.mqtt.client as mqtt
import redis
import requests
from dotenv import load_dotenv
from flask import Flask, Response, jsonify, request

from config import DEFAULT_THRESHOLDS, thresholds_to_ica_ranges
from false_positive_filter import FalsePositiveFilter, format_discarded, reading_source
from sync_client import (
    BackendClient,
    build_ingest_payload,
    classify_http_status,
    normalize_measured_at,
    parse_iso_utc,
    utc_now_iso,
)
from water_quality import compute_ica, to_float

load_dotenv()

REDIS_KEY_CONFIG = "edge:config"
REDIS_KEY_EXECUTED_CMDS = "edge:executed_commands"
REDIS_KEY_ACK_QUEUE = "edge:ack_queue"
REDIS_KEY_PAIRING = "edge:pairing"
DEFAULT_CLOUD_API = "https://yaku-backend-hjbmb2btfzece4c0.brazilsouth-01.azurewebsites.net"
SUPPORTED_COMMANDS = frozenset({"PUMP1_ON", "PUMP1_OFF", "PUMP2_ON", "PUMP2_OFF"})


def _derive_base_url(api_url: str, explicit_base: str) -> str:
    if explicit_base.strip():
        return explicit_base.strip().rstrip("/")
    marker = "/api/"
    if marker in api_url:
        return api_url.split(marker, 1)[0].rstrip("/")
    return api_url.rstrip("/")


class PairingError(Exception):
    """El código de vinculación no es válido o el backend lo rechazó."""


def parse_pairing_code(code: str) -> tuple[str, str]:
    """Convierte el código de vinculación `<idGranja>:<clave>` en (farm_id, farm_token)."""
    raw = (code or "").strip().replace(" ", "")
    if ":" not in raw:
        raise PairingError("El código debe tener la forma 15:clave-de-la-granja (copia el de la web).")
    farm_id, token = raw.split(":", 1)
    if not farm_id.isdigit() or not token:
        raise PairingError("El código no es válido: revisa que lo copiaste completo desde la web.")
    return farm_id, token


class EdgeRuntime:
    """Núcleo del nodo Edge: filtrado, ICA, reacción local, cola Redis y sincronización."""

    def __init__(
        self,
        redis_client: Any,
        backend_client: BackendClient,
        redis_queue: str = "telemetry_queue",
        mqtt_publisher: Any | None = None,
        forecaster: Any | None = None,
    ) -> None:
        self.redis = redis_client
        self.backend = backend_client
        self.redis_queue = redis_queue
        self.mqtt_publisher = mqtt_publisher
        self.forecaster = forecaster
        self.telemetry_filter = FalsePositiveFilter()

        self.simulated_offline = False
        self.auth_paused = False
        self.auth_error: str | None = None
        self.discarded_count = 0
        self.last_backend_response: dict[str, Any] = {"statusCode": None, "message": "Sin envíos aún", "at": None}
        self.local_pumps: dict[str, dict[int, bool]] = {}
        self.last_readings: dict[str, dict[str, Any]] = {}
        self.forecasts: dict[str, dict[str, Any]] = {}
        self._last_care_by_pond: dict[int, str | None] = {}
        self._lock = threading.Lock()
        self._stop_event = threading.Event()

    # ------------------------------------------------------------------
    # Configuración y umbrales en Redis
    # ------------------------------------------------------------------
    def get_cached_config(self) -> dict[str, Any] | None:
        raw = self.redis.get(REDIS_KEY_CONFIG)
        if not raw:
            return None
        try:
            return json.loads(raw)
        except Exception:
            return None

    def get_pond_info_for_device(self, device_id: str | None, pond_id: Any = None) -> dict[str, Any]:
        cfg = self.get_cached_config()
        if cfg and isinstance(cfg.get("ponds"), list):
            for pond in cfg["ponds"]:
                if device_id and device_id in (pond.get("deviceIds") or []):
                    return pond
            if pond_id is not None:
                for pond in cfg["ponds"]:
                    if str(pond.get("pondId")) == str(pond_id):
                        return pond
            if cfg["ponds"]:
                return cfg["ponds"][0]

        resolved_pond = int(pond_id) if str(pond_id).isdigit() else 1
        return {
            "pondId": resolved_pond,
            "species": "TRUCHA",
            "deviceIds": [device_id] if device_id else [],
            "thresholds": dict(DEFAULT_THRESHOLDS),
            "lastCareAt": None,
        }

    # ------------------------------------------------------------------
    # Vinculación con la granja (sin reiniciar)
    # ------------------------------------------------------------------
    def is_paired(self) -> bool:
        return self.backend.is_paired()

    def pairing_info(self) -> dict[str, Any]:
        base = self.backend.api_base_url
        return {
            "paired": self.is_paired(),
            "farmId": self.backend.farm_id or None,
            "apiBaseUrl": base,
            "mode": "mock" if "mock" in base else "cloud",
        }

    def restore_pairing(self) -> bool:
        """Recupera la vinculación guardada en Redis (sobrevive a reinicios)."""
        raw = self.redis.get(REDIS_KEY_PAIRING)
        if not raw:
            return False
        try:
            data = json.loads(raw)
            self.backend.set_credentials(data["farmId"], data["farmToken"], data.get("apiBaseUrl"))
            return True
        except Exception as exc:
            print(f"[PAIRING] No se pudo restaurar la vinculación guardada: {exc}")
            return False

    def pair(self, code: str, api_base_url: str | None = None) -> dict[str, Any]:
        """Valida el código contra el backend y, si es correcto, cambia de granja en caliente."""
        farm_id, token = parse_pairing_code(code)
        base = (api_base_url or os.getenv("CLOUD_API_BASE_URL", DEFAULT_CLOUD_API)).strip().rstrip("/")
        probe = BackendClient(
            api_base_url=base,
            api_ingest_url=f"{base}/api/v1/telemetry/manual-ingest",
            farm_id=farm_id,
            farm_token=token,
        )
        try:
            resp = probe.get_config()
        except requests.exceptions.RequestException as exc:
            raise PairingError(f"No hay conexión con Verifish ({base}): {str(exc)[:80]}") from exc
        if resp.status_code in (401, 403):
            raise PairingError("Verifish rechazó el código. Cópialo de nuevo desde Conectar Edge en la web.")
        if resp.status_code != 200:
            raise PairingError(f"Verifish respondió HTTP {resp.status_code}. Intenta de nuevo en un momento.")

        self.backend.set_credentials(farm_id, token, base)
        self.redis.set(REDIS_KEY_PAIRING, json.dumps({"farmId": farm_id, "farmToken": token, "apiBaseUrl": base}))
        self.redis.delete(REDIS_KEY_CONFIG)
        with self._lock:
            self.auth_paused = False
            self.auth_error = None
        self.poll_config_once()
        return self.pairing_info()

    def unpair(self) -> dict[str, Any]:
        self.redis.delete(REDIS_KEY_PAIRING)
        self.redis.delete(REDIS_KEY_CONFIG)
        self.backend.set_credentials("", "")
        return self.pairing_info()

    def poll_config_once(self) -> bool:
        if self.simulated_offline or not self.is_paired():
            return False
        try:
            resp = self.backend.get_config()
            if resp.status_code == 200:
                with self._lock:
                    self.auth_paused = False
                    self.auth_error = None
                cfg = resp.json()
                self.redis.set(REDIS_KEY_CONFIG, json.dumps(cfg))
                for pond in cfg.get("ponds", []) or []:
                    pid = pond.get("pondId")
                    if pid is None:
                        continue
                    pid_int = int(pid)
                    new_care = pond.get("lastCareAt")
                    prev_care = self._last_care_by_pond.get(pid_int)
                    if pid_int in self._last_care_by_pond and new_care != prev_care:
                        self._on_care_updated(pid_int, new_care)
                    self._last_care_by_pond[pid_int] = new_care
                return True
            if resp.status_code in (401, 403):
                with self._lock:
                    self.auth_paused = True
                    self.auth_error = f"HTTP {resp.status_code} obteniendo configuración"
            return False
        except requests.exceptions.RequestException as exc:
            print(f"[CONFIG] Sin conexión, conservando copia en Redis: {exc}")
            return False
        except Exception as exc:
            print(f"[CONFIG] Error procesando configuración: {exc}")
            return False

    def _on_care_updated(self, pond_id: int, last_care_at: str | None) -> None:
        print(f"[CARE] Reiniciando ventana de estanque {pond_id} (lastCareAt={last_care_at})")
        with self._lock:
            self.forecasts.pop(str(pond_id), None)
        if self.forecaster is not None and hasattr(self.forecaster, "reset_pond"):
            self.forecaster.reset_pond(pond_id)

    # ------------------------------------------------------------------
    # Órdenes desde backend y ACK
    # ------------------------------------------------------------------
    def poll_commands_once(self) -> int:
        if self.simulated_offline or not self.is_paired():
            return 0
        added = 0
        try:
            resp = self.backend.get_commands()
            if resp.status_code != 200:
                if resp.status_code in (401, 403):
                    with self._lock:
                        self.auth_paused = True
                        self.auth_error = f"HTTP {resp.status_code} consultando órdenes"
                return 0

            with self._lock:
                self.auth_paused = False
                self.auth_error = None
            data = resp.json()
            now = parse_iso_utc(utc_now_iso())
            for cmd in data.get("commands", []) or []:
                cmd_id = str(cmd.get("commandId") or "").strip()
                device_id = str(cmd.get("deviceId") or "").strip()
                command_name = str(cmd.get("command") or "").strip()
                if not cmd_id or not device_id or not command_name:
                    continue

                exp = parse_iso_utc(cmd.get("expiresAt"))
                if exp is not None and now is not None and exp <= now:
                    print(f"[CMD] Orden vencida ignorada: {cmd_id}")
                    continue

                if self.redis.sismember(REDIS_KEY_EXECUTED_CMDS, cmd_id):
                    continue

                pending_key = f"edge:pending_cmds:{device_id}"
                existing_raw = self.redis.lrange(pending_key, 0, -1)
                if any(json.loads(x).get("commandId") == cmd_id for x in existing_raw):
                    continue

                self.redis.rpush(pending_key, json.dumps(cmd))
                added += 1
                if self.mqtt_publisher is not None:
                    try:
                        self.mqtt_publisher.publish(f"yaku/command/devices/{device_id}", command_name)
                    except Exception:
                        pass
            return added
        except requests.exceptions.RequestException as exc:
            print(f"[CMD] Error de red consultando órdenes: {exc}")
            return 0
        except Exception as exc:
            print(f"[CMD] Error inesperado consultando órdenes: {exc}")
            return 0

    def _pop_pending_commands(self, device_id: str) -> list[dict[str, Any]]:
        if not device_id:
            return []
        pending_key = f"edge:pending_cmds:{device_id}"
        cmds: list[dict[str, Any]] = []
        now = parse_iso_utc(utc_now_iso())

        while True:
            raw = self.redis.lpop(pending_key)
            if raw is None:
                break
            try:
                cmd = json.loads(raw)
            except Exception:
                continue
            cmd_id = str(cmd.get("commandId") or "")
            if not cmd_id or self.redis.sismember(REDIS_KEY_EXECUTED_CMDS, cmd_id):
                continue

            exp = parse_iso_utc(cmd.get("expiresAt"))
            if exp is not None and now is not None and exp <= now:
                continue

            self.redis.sadd(REDIS_KEY_EXECUTED_CMDS, cmd_id)
            executed_at = utc_now_iso()
            cmd_name = str(cmd.get("command") or "").strip().upper()
            if cmd_name in SUPPORTED_COMMANDS:
                cmds.append({"commandId": cmd_id, "command": cmd_name, "source": "remote"})
                self._send_or_queue_ack(cmd_id, "EXECUTED", executed_at)
            else:
                print(f"[CMD] Comando no soportado '{cmd_name}' ({cmd_id}); confirmando FAILED")
                self._send_or_queue_ack(cmd_id, "FAILED", executed_at)
        return cmds

    def _send_or_queue_ack(self, command_id: str, status: str, executed_at: str) -> None:
        ack_item = {"commandId": command_id, "status": status, "executedAt": executed_at}
        if self.simulated_offline:
            self.redis.rpush(REDIS_KEY_ACK_QUEUE, json.dumps(ack_item))
            return
        try:
            resp = self.backend.ack_command(command_id, status=status, executed_at=executed_at)
            if classify_http_status(resp.status_code) == "retry":
                self.redis.rpush(REDIS_KEY_ACK_QUEUE, json.dumps(ack_item))
        except requests.exceptions.RequestException:
            self.redis.rpush(REDIS_KEY_ACK_QUEUE, json.dumps(ack_item))

    def flush_ack_queue_once(self) -> int:
        if self.simulated_offline:
            return 0
        sent = 0
        while True:
            raw = self.redis.lpop(REDIS_KEY_ACK_QUEUE)
            if raw is None:
                break
            try:
                item = json.loads(raw)
                resp = self.backend.ack_command(item["commandId"], item["status"], item["executedAt"])
                kind = classify_http_status(resp.status_code)
                if kind == "retry":
                    self.redis.lpush(REDIS_KEY_ACK_QUEUE, raw)
                    break
                sent += 1
            except requests.exceptions.RequestException:
                self.redis.lpush(REDIS_KEY_ACK_QUEUE, raw)
                break
            except Exception:
                continue
        return sent

    # ------------------------------------------------------------------
    # Reacción local por umbrales (E5) e ingesta (E3/E7)
    # ------------------------------------------------------------------
    def evaluate_local_reaction(
        self,
        device_id: str,
        filtered: dict[str, Any],
        ica: float | None,
        thresholds: dict[str, Any],
    ) -> tuple[dict[int, bool], list[dict[str, Any]]]:
        ph = to_float(filtered.get("ph"))
        temp = to_float(filtered.get("temperature"))
        turb = to_float(filtered.get("turbidity"))

        min_ph = float(thresholds.get("minPh", DEFAULT_THRESHOLDS["minPh"]))
        max_ph = float(thresholds.get("maxPh", DEFAULT_THRESHOLDS["maxPh"]))
        min_temp = float(thresholds.get("minTemperature", DEFAULT_THRESHOLDS["minTemperature"]))
        max_temp = float(thresholds.get("maxTemperature", DEFAULT_THRESHOLDS["maxTemperature"]))
        max_turb = float(thresholds.get("maxTurbidity", DEFAULT_THRESHOLDS["maxTurbidity"]))
        min_ica = float(thresholds.get("minIca", DEFAULT_THRESHOLDS["minIca"]))

        pump1_needed = False
        if ph is not None and (ph < min_ph or ph > max_ph):
            pump1_needed = True
        if temp is not None and (temp < min_temp or temp > max_temp):
            pump1_needed = True
        if ica is not None and ica < min_ica:
            pump1_needed = True

        pump2_needed = turb is not None and turb > max_turb

        with self._lock:
            prev = dict(self.local_pumps.get(device_id, {1: False, 2: False}))
            desired = {1: pump1_needed, 2: pump2_needed}
            self.local_pumps[device_id] = desired

        emitted: list[dict[str, Any]] = []
        for num in (1, 2):
            if desired[num] != prev[num]:
                cmd_name = f"PUMP{num}_{'ON' if desired[num] else 'OFF'}"
                emitted.append({"command": cmd_name, "source": "local_threshold"})
        return desired, emitted

    def ingest_reading(self, raw_data: dict[str, Any], topic: str = "") -> dict[str, Any]:
        """Filtra picos, calcula ICA, evalúa reacción local, ejecuta IA y encola en Redis."""
        data = dict(raw_data)
        data["measuredAt"] = normalize_measured_at(data.get("measuredAt"))

        source = reading_source(data, topic)
        filtered, discarded = self.telemetry_filter.apply(data, source)
        for line in format_discarded(source, discarded):
            print(line)

        device_id = str(filtered.get("deviceId") or source).strip()
        pond = self.get_pond_info_for_device(device_id, filtered.get("pondId"))
        thresholds = pond.get("thresholds") or dict(DEFAULT_THRESHOLDS)
        pond_id = int(pond.get("pondId", 1))

        ica = compute_ica(filtered, ranges=thresholds_to_ica_ranges(thresholds))
        local_pumps, local_cmds = self.evaluate_local_reaction(device_id, filtered, ica, thresholds)

        # Encolar lectura filtrada en Redis para sincronización resiliente hacia backend
        self.redis.lpush(self.redis_queue, json.dumps(filtered))

        # Pronóstico de pH (aislado: nunca detiene monitoreo ni reacción local)
        forecast_result = None
        if self.forecaster is not None:
            try:
                forecast_result = self.forecaster.process_reading(
                    pond_id=pond_id,
                    device_id=device_id,
                    measured_at=filtered["measuredAt"],
                    observed_ph=to_float(filtered.get("ph")),
                    thresholds=thresholds,
                    last_care_at=pond.get("lastCareAt"),
                    backend_client=None if self.simulated_offline else self.backend,
                )
                if forecast_result is not None:
                    with self._lock:
                        self.forecasts[str(pond_id)] = forecast_result
                else:
                    with self._lock:
                        self.forecasts.pop(str(pond_id), None)
            except Exception as exc:
                print(f"[FORECAST] Error aislado en modelo de pH: {exc}")

        remote_cmds = self._pop_pending_commands(device_id)
        all_cmds = local_cmds + remote_cmds

        with self._lock:
            self.last_readings[device_id] = {
                "measuredAt": filtered["measuredAt"],
                "ph": to_float(filtered.get("ph")),
                "temperature": to_float(filtered.get("temperature")),
                "turbidity": to_float(filtered.get("turbidity")),
                "ica": ica,
                "discarded": list(discarded.keys()),
            }

        return {
            "status": "ok",
            "deviceId": device_id,
            "pondId": pond_id,
            "ica": ica,
            "filtered": filtered,
            "discarded": list(discarded.keys()),
            "thresholds": thresholds,
            "localPumps": {str(k): v for k, v in local_pumps.items()},
            "commands": all_cmds,
            "forecast": forecast_result,
        }

    # ------------------------------------------------------------------
    # Sincronizador (Redis -> Backend) con manejo estricto HTTP (E3)
    # ------------------------------------------------------------------
    def sync_once(self) -> tuple[str, float]:
        """Procesa un elemento de la cola Redis. Devuelve (estado, segundos_sleep)."""
        if self.simulated_offline:
            return "offline", 1.0
        if not self.is_paired():
            return "offline", 2.0

        self.flush_ack_queue_once()

        raw = self.redis.rpop(self.redis_queue)
        if not raw:
            return "empty", 1.0

        try:
            data = json.loads(raw)
            pond = self.get_pond_info_for_device(data.get("deviceId"), data.get("pondId"))
            api_data = build_ingest_payload(data, thresholds=pond.get("thresholds"))
        except Exception as exc:
            print(f"[SISTEMA] Descartando lectura corrupta en cola: {exc}")
            with self._lock:
                self.discarded_count += 1
            return "discarded", 0.0

        try:
            resp = self.backend.post_telemetry(api_data)
            kind = classify_http_status(resp.status_code)
            with self._lock:
                self.last_backend_response = {
                    "statusCode": resp.status_code,
                    "message": kind,
                    "at": utc_now_iso(),
                }

            if kind == "success":
                with self._lock:
                    self.auth_paused = False
                    self.auth_error = None
                return "success", 0.0

            if kind == "discard":
                print(f"[API] Rechazo definitivo HTTP {resp.status_code}; descartando lectura de {api_data.get('deviceId')}")
                with self._lock:
                    self.discarded_count += 1
                return "discarded", 0.0

            if kind == "auth_error":
                print(f"[API] Error de credenciales HTTP {resp.status_code}; pausando envíos sin borrar datos.")
                self.redis.rpush(self.redis_queue, raw)
                with self._lock:
                    self.auth_paused = True
                    self.auth_error = f"HTTP {resp.status_code}: revisa FARM_ID y FARM_TOKEN"
                return "auth_error", 15.0

            # retry (408, 429, 5xx)
            self.redis.rpush(self.redis_queue, raw)
            return "retry", 1.0

        except requests.exceptions.RequestException as exc:
            print(f"[RED] Sin internet o API caída: {exc}")
            self.redis.rpush(self.redis_queue, raw)
            with self._lock:
                self.last_backend_response = {"statusCode": 0, "message": str(exc)[:120], "at": utc_now_iso()}
            return "retry", 1.0

    def get_status_snapshot(self) -> dict[str, Any]:
        queue_count = self.redis.llen(self.redis_queue)
        cfg = self.get_cached_config()
        with self._lock:
            return {
                "online": not self.simulated_offline,
                "simulatedOffline": self.simulated_offline,
                "authPaused": self.auth_paused,
                "authError": self.auth_error,
                "queueCount": queue_count,
                "discardedCount": self.discarded_count,
                "lastBackendResponse": dict(self.last_backend_response),
                "config": cfg,
                "pumps": {dev: {str(k): v for k, v in p.items()} for dev, p in self.local_pumps.items()},
                "lastReadings": dict(self.last_readings),
                "forecasts": dict(self.forecasts),
            }

    def start_workers(self, poll_config_interval: float = 15.0, poll_commands_interval: float = 5.0) -> None:
        def _sync_loop() -> None:
            backoff = 1.0
            max_backoff = 60.0
            while not self._stop_event.is_set():
                status, suggested_wait = self.sync_once()
                if status in ("success", "discarded"):
                    backoff = 1.0
                    if suggested_wait > 0:
                        self._stop_event.wait(suggested_wait)
                elif status == "empty":
                    backoff = 1.0
                    self._stop_event.wait(1.0)
                elif status == "auth_error":
                    self._stop_event.wait(suggested_wait)
                elif status == "offline":
                    self._stop_event.wait(1.0)
                else:
                    self._stop_event.wait(backoff)
                    backoff = min(backoff * 2.0, max_backoff)

        def _config_loop() -> None:
            while not self._stop_event.is_set():
                self.poll_config_once()
                self._stop_event.wait(poll_config_interval)

        def _commands_loop() -> None:
            while not self._stop_event.is_set():
                self.poll_commands_once()
                self._stop_event.wait(poll_commands_interval)

        for target in (_sync_loop, _config_loop, _commands_loop):
            threading.Thread(target=target, daemon=True).start()

    def stop_workers(self) -> None:
        self._stop_event.set()


def create_app(runtime: EdgeRuntime) -> Flask:
    app = Flask(__name__)
    app.extensions["edge_runtime"] = runtime

    @app.get("/health")
    def health():
        return jsonify({"status": "ok", "service": "edge-processor"}), 200

    @app.post("/ingest")
    def ingest_http():
        data = request.get_json(silent=True)
        if not isinstance(data, dict):
            return jsonify({"status": "error", "message": "JSON inválido"}), 400

        result = runtime.ingest_reading(data)

        wants_legacy = "text/plain" in (request.headers.get("Accept") or "") or request.args.get("format") == "legacy"
        if wants_legacy:
            th = result["thresholds"]
            resp_str = f"CFG:{th.get('maxTemperature', 18.0)},{th.get('maxTurbidity', 25.0)}"
            if result["commands"]:
                resp_str += f",{result['commands'][0]['command']}"
            return Response(resp_str + "\n", status=200, mimetype="text/plain")

        return jsonify(result), 200

    @app.get("/queue")
    def get_queue():
        try:
            items_raw = runtime.redis.lrange(runtime.redis_queue, 0, -1)
            items = []
            for item in items_raw:
                try:
                    items.append(json.loads(item))
                except Exception:
                    items.append(item)
            return jsonify({"status": "ok", "count": len(items), "queue": items}), 200
        except Exception as exc:
            return jsonify({"status": "error", "message": str(exc)}), 500

    @app.get("/status")
    def get_status():
        return jsonify(runtime.get_status_snapshot()), 200

    @app.get("/pairing")
    def get_pairing():
        return jsonify(runtime.pairing_info()), 200

    @app.post("/pairing")
    def post_pairing():
        data = request.get_json(silent=True) or {}
        try:
            info = runtime.pair(str(data.get("code", "")), data.get("apiBaseUrl"))
            return jsonify(info), 200
        except PairingError as exc:
            return jsonify({"error": str(exc)}), 400

    @app.delete("/pairing")
    def delete_pairing():
        return jsonify(runtime.unpair()), 200

    @app.post("/debug/offline")
    def set_offline():
        payload = request.get_json(silent=True) or {}
        runtime.simulated_offline = bool(payload.get("offline", False))
        return jsonify({"simulatedOffline": runtime.simulated_offline}), 200

    return app


def main() -> None:
    mqtt_broker = os.getenv("MQTT_BROKER", "localhost")
    mqtt_port = int(os.getenv("MQTT_PORT", "1883"))
    mqtt_topic = os.getenv("MQTT_TOPIC", "yaku/telemetria/pond/#")

    redis_host = os.getenv("REDIS_HOST", "localhost")
    redis_port = int(os.getenv("REDIS_PORT", "6379"))
    redis_queue = os.getenv("REDIS_QUEUE", "telemetry_queue")

    api_url = os.getenv("API_URL", "http://localhost:8080/api/v1/telemetry/manual-ingest")
    api_base_url = _derive_base_url(api_url, os.getenv("API_BASE_URL", ""))
    farm_id = os.getenv("FARM_ID", "").strip()
    farm_token = os.getenv("FARM_TOKEN", "").strip()
    poll_config_interval = float(os.getenv("POLL_CONFIG_INTERVAL", "15"))
    poll_commands_interval = float(os.getenv("POLL_COMMANDS_INTERVAL", "5"))

    if farm_id and not farm_id.isdigit():
        print("FARM_ID debe ser numérico (el backend lo recibe como Long en X-Farm-Id).")
        sys.exit(1)
    if not farm_id or not farm_token:
        print("[PAIRING] Sin FARM_ID/FARM_TOKEN: el Edge espera el código de vinculación en el panel (puerto 5001).")

    try:
        redis_client = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)
        redis_client.ping()
        print("Conectado a Redis")
    except Exception as exc:
        print(f"Error conectando a Redis: {exc}")
        sys.exit(1)

    mqtt_client = mqtt.Client(client_id="YakuEdgeProcessor")
    backend_client = BackendClient(
        api_base_url=api_base_url,
        api_ingest_url=api_url,
        farm_id=farm_id,
        farm_token=farm_token,
    )

    forecaster = None
    try:
        from ph_forecaster import PhForecaster  # noqa: WPS433

        forecaster = PhForecaster()
    except ImportError:
        forecaster = None
    except Exception as exc:
        print(f"[FORECAST] No se pudo inicializar PhForecaster, el monitoreo continúa: {exc}")

    runtime = EdgeRuntime(
        redis_client=redis_client,
        backend_client=backend_client,
        redis_queue=redis_queue,
        mqtt_publisher=mqtt_client,
        forecaster=forecaster,
    )
    if runtime.restore_pairing():
        print(f"[PAIRING] Vinculación restaurada: granja {backend_client.farm_id}")

    def on_connect(client, userdata, flags, rc):
        if rc == 0:
            print(f"Conectado a Mosquitto MQTT en {mqtt_broker}")
            client.subscribe(mqtt_topic)
        else:
            print(f"Fallo al conectar a MQTT. Código: {rc}")

    def on_message(client, userdata, msg):
        payload = msg.payload.decode("utf-8")
        try:
            data = json.loads(payload)
            if isinstance(data, dict):
                runtime.ingest_reading(data, topic=msg.topic)
        except json.JSONDecodeError:
            print("[ERROR] El payload MQTT no es un JSON válido")

    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message
    mqtt_client.connect(mqtt_broker, mqtt_port, 60)
    mqtt_client.loop_start()

    runtime.start_workers(
        poll_config_interval=poll_config_interval,
        poll_commands_interval=poll_commands_interval,
    )

    app = create_app(runtime)
    print("\n[FLASK] Iniciando Servidor Edge en puerto 5000...")
    try:
        app.run(host="0.0.0.0", port=5000, debug=False, use_reloader=False)
    except KeyboardInterrupt:
        runtime.stop_workers()
        mqtt_client.loop_stop()
        mqtt_client.disconnect()


if __name__ == "__main__":
    main()
