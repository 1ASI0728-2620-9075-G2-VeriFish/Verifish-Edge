from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from typing import Any

import requests

from config import thresholds_to_ica_ranges
from signing import sign, sign_get
from water_quality import compute_ica, to_float


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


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


def normalize_measured_at(raw: Any) -> str:
    if isinstance(raw, str):
        parsed = parse_iso_utc(raw)
        if parsed is not None:
            return parsed.strftime("%Y-%m-%dT%H:%M:%SZ")
    return utc_now_iso()


def build_ingest_payload(
    data: dict[str, Any],
    thresholds: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Construye el JSON para /manual-ingest omitiendo sensores ausentes y agregando measuredAt."""
    payload: dict[str, Any] = {
        "deviceId": data.get("deviceId"),
        "measuredAt": normalize_measured_at(data.get("measuredAt")),
    }

    for key in ("temperature", "turbidity", "ph"):
        val = to_float(data.get(key))
        if val is not None:
            payload[key] = round(val, 2)

    ica = compute_ica(payload, ranges=thresholds_to_ica_ranges(thresholds))
    if ica is not None:
        payload["ica"] = ica

    return payload


def classify_http_status(status_code: int) -> str:
    """Clasifica respuestas HTTP según el contrato Edge <-> Backend v1."""
    if 200 <= status_code < 300:
        return "success"
    if status_code in (400, 404, 422):
        return "discard"
    if status_code in (401, 403):
        return "auth_error"
    return "retry"


class BackendClient:
    """Cliente HTTP firmado con HMAC-SHA256 para el contrato Edge <-> Backend v1."""

    def __init__(
        self,
        api_base_url: str,
        api_ingest_url: str,
        farm_id: str,
        farm_token: str,
        timeout: float = 5.0,
        session: Any | None = None,
    ) -> None:
        self.api_base_url = api_base_url.rstrip("/")
        self.api_ingest_url = api_ingest_url.strip()
        self.farm_id = str(farm_id).strip()
        self.farm_token = str(farm_token).strip()
        self.timeout = timeout
        self._http = session or requests

    def is_paired(self) -> bool:
        """True si hay granja y clave para firmar las peticiones."""
        return bool(self.farm_id) and bool(self.farm_token)

    def set_credentials(self, farm_id: str, farm_token: str, api_base_url: str | None = None) -> None:
        """Cambia la granja vinculada en caliente (sin reiniciar el Edge)."""
        self.farm_id = str(farm_id).strip()
        self.farm_token = str(farm_token).strip()
        if api_base_url:
            self.api_base_url = api_base_url.rstrip("/")
            self.api_ingest_url = f"{self.api_base_url}/api/v1/telemetry/manual-ingest"

    def _post_json(self, url: str, payload: dict[str, Any]) -> requests.Response:
        body = json.dumps(payload, separators=(",", ":"))
        headers = {
            "Content-Type": "application/json",
            "X-Farm-Id": self.farm_id,
            "X-Signature": sign(body, self.farm_token),
        }
        return self._http.post(url, data=body.encode("utf-8"), headers=headers, timeout=self.timeout)

    def _get(self, path: str) -> requests.Response:
        ts = str(int(time.time()))
        headers = {
            "X-Farm-Id": self.farm_id,
            "X-Timestamp": ts,
            "X-Signature": sign_get(path, ts, self.farm_token),
        }
        return self._http.get(f"{self.api_base_url}{path}", headers=headers, timeout=self.timeout)

    def post_telemetry(self, payload: dict[str, Any]) -> requests.Response:
        return self._post_json(self.api_ingest_url, payload)

    def get_config(self) -> requests.Response:
        return self._get("/api/v1/edge/config")

    def get_commands(self) -> requests.Response:
        return self._get("/api/v1/edge/commands")

    def ack_command(self, command_id: str, status: str = "EXECUTED", executed_at: str | None = None) -> requests.Response:
        body = {"status": status, "executedAt": executed_at or utc_now_iso()}
        return self._post_json(f"{self.api_base_url}/api/v1/edge/commands/{command_id}/ack", body)

    def post_forecast(self, payload: dict[str, Any]) -> requests.Response:
        return self._post_json(f"{self.api_base_url}/api/v1/edge/forecasts", payload)
