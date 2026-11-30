from __future__ import annotations

import threading
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import joblib
import numpy as np

from config import DEFAULT_THRESHOLDS
from ph_model.generate_dataset import BUCKET_SECONDS, WINDOW_BUCKETS, resample_15s_medians
from ph_model.train_model import MODEL_PATH, find_first_crossing
from sync_client import parse_iso_utc


def _pad_buckets(buckets: list[float], target_len: int = WINDOW_BUCKETS) -> list[float]:
    """Completa hacia la izquierda si hay entre min_buckets y 20 cubetas conservando la pendiente."""
    if len(buckets) >= target_len:
        return buckets[-target_len:]
    missing = target_len - len(buckets)
    if len(buckets) >= 2:
        step = (buckets[-1] - buckets[0]) / float(len(buckets) - 1)
    else:
        step = 0.0
    prefix = [round(buckets[0] - step * (missing - i), 4) for i in range(missing)]
    return prefix + list(buckets)


class PhForecaster:
    """Ejecuta inferencia lineal de pH (+1/+3/+5 min) y envía pronósticos preventivos."""

    def __init__(
        self,
        artifact_path: Path | str = MODEL_PATH,
        min_buckets: int = 6,
        min_send_interval_seconds: float = 60.0,
    ) -> None:
        self.artifact_path = Path(artifact_path)
        self.min_buckets = max(2, int(min_buckets))
        self.min_send_interval_seconds = float(min_send_interval_seconds)

        artifact = joblib.load(self.artifact_path)
        self.model = artifact["model"]
        self.model_version: str = str(artifact.get("model_version", "ph-lr-1"))
        self.bucket_seconds: int = int(artifact.get("bucket_seconds", BUCKET_SECONDS))
        self.window_buckets: int = int(artifact.get("window_buckets", WINDOW_BUCKETS))

        self._samples_by_pond: dict[int, list[tuple[float, float]]] = {}
        self._last_care_by_pond: dict[int, str | None] = {}
        self._last_sent_at_by_pond: dict[int, float] = {}
        self._last_preventive_by_pond: dict[int, bool] = {}
        self._lock = threading.Lock()

    def reset_pond(self, pond_id: int) -> None:
        """Reinicia la ventana de lecturas del estanque tras un mantenimiento."""
        with self._lock:
            pid = int(pond_id)
            self._samples_by_pond.pop(pid, None)
            self._last_sent_at_by_pond.pop(pid, None)
            self._last_preventive_by_pond.pop(pid, None)

    def should_send(self, pond_id: int, preventive: bool, now_epoch: float) -> bool:
        """Envía como máximo cada 60 s por estanque o de inmediato cuando empieza un riesgo."""
        pid = int(pond_id)
        prev_preventive = self._last_preventive_by_pond.get(pid, False)
        if preventive and not prev_preventive:
            return True
        last_sent = self._last_sent_at_by_pond.get(pid)
        if last_sent is None:
            return True
        return (now_epoch - last_sent) >= self.min_send_interval_seconds

    def process_reading(
        self,
        pond_id: int,
        device_id: str,
        measured_at: str,
        observed_ph: float | None,
        thresholds: dict[str, Any] | None = None,
        last_care_at: str | None = None,
        backend_client: Any | None = None,
    ) -> dict[str, Any] | None:
        """Registra una lectura filtrada de pH, pronostica cruce y despacha al backend si corresponde."""
        if observed_ph is None:
            return None

        dt = parse_iso_utc(measured_at) or datetime.now(timezone.utc)
        epoch = dt.timestamp()
        pid = int(pond_id)

        with self._lock:
            if pid in self._last_care_by_pond and self._last_care_by_pond[pid] != last_care_at:
                self._samples_by_pond.pop(pid, None)
                self._last_sent_at_by_pond.pop(pid, None)
                self._last_preventive_by_pond.pop(pid, None)
            self._last_care_by_pond[pid] = last_care_at

            samples = self._samples_by_pond.setdefault(pid, [])
            samples.append((epoch, float(observed_ph)))
            # Mantener como máximo ~10 minutos recientes
            cutoff = epoch - (self.window_buckets * self.bucket_seconds * 2)
            if len(samples) > 200:
                samples[:] = [s for s in samples if s[0] >= cutoff]

            buckets = resample_15s_medians(samples, bucket_seconds=self.bucket_seconds)
            if len(buckets) < self.min_buckets:
                return None

            window = _pad_buckets(buckets, target_len=self.window_buckets)

        features = np.asarray(window, dtype=float).reshape(1, -1)
        raw_preds = self.model.predict(features)[0]
        preds = (float(raw_preds[0]), float(raw_preds[1]), float(raw_preds[2]))

        th = thresholds or DEFAULT_THRESHOLDS
        min_ph = float(th.get("minPh", DEFAULT_THRESHOLDS["minPh"]))
        max_ph = float(th.get("maxPh", DEFAULT_THRESHOLDS["maxPh"]))

        preventive, target_minutes, limit, limit_type = find_first_crossing(
            observed_ph=float(observed_ph),
            preds=preds,
            min_ph=min_ph,
            max_ph=max_ph,
        )

        if preventive and target_minutes is not None and limit is not None:
            target_dt = dt + timedelta(minutes=target_minutes)
            target_at = target_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
            predicted_ph = round(limit, 2)
            limit_val: float | None = round(limit, 2)
        else:
            target_at = None
            predicted_ph = round(preds[2], 2)
            limit_val = None
            limit_type = None

        payload: dict[str, Any] = {
            "forecastId": str(uuid.uuid4()),
            "pondId": pid,
            "deviceId": str(device_id),
            "measuredAt": dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "observedPh": round(float(observed_ph), 2),
            "predictedPh": predicted_ph,
            "targetAt": target_at,
            "limit": limit_val,
            "limitType": limit_type,
            "preventive": bool(preventive),
            "modelVersion": self.model_version,
        }

        with self._lock:
            send_now = self.should_send(pid, bool(preventive), epoch)
            if send_now and backend_client is not None:
                try:
                    resp = backend_client.post_forecast(payload)
                    if 200 <= resp.status_code < 300:
                        self._last_sent_at_by_pond[pid] = epoch
                except Exception as exc:
                    print(f"[FORECAST] No se pudo enviar pronóstico al backend: {exc}")
            self._last_preventive_by_pond[pid] = bool(preventive)

        return payload
