from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import joblib
import numpy as np
from sklearn.linear_model import LinearRegression

from ph_model.generate_dataset import (
    BUCKET_SECONDS,
    WINDOW_BUCKETS,
    generate_series_dataset,
    series_to_windows,
)

MODEL_VERSION = "ph-lr-1"
ARTIFACTS_DIR = Path(__file__).resolve().parent / "artifacts"
MODEL_PATH = ARTIFACTS_DIR / "ph_lr_v1.joblib"
METRICS_PATH = ARTIFACTS_DIR / "metrics.json"


def find_first_crossing(
    observed_ph: float,
    preds: tuple[float, float, float],
    min_ph: float = 6.5,
    max_ph: float = 8.0,
) -> tuple[bool, float | None, float | None, str | None]:
    """Interpola linealmente en (0, 1, 3, 5) min para hallar el primer cruce del rango [min_ph, max_ph].

    Retorna (preventive, target_minutes, limit, limit_type).
    """
    if observed_ph < min_ph or observed_ph > max_ph:
        return False, None, None, None

    points = [
        (0.0, float(observed_ph)),
        (1.0, float(preds[0])),
        (3.0, float(preds[1])),
        (5.0, float(preds[2])),
    ]

    for (t0, y0), (t1, y1) in zip(points, points[1:]):
        dy = y1 - y0
        if dy < 0 and y1 <= min_ph <= y0:
            frac = (min_ph - y0) / dy if dy != 0 else 0.0
            t_cross = t0 + frac * (t1 - t0)
            return True, round(t_cross, 2), float(min_ph), "MIN"
        if dy > 0 and y0 <= max_ph <= y1:
            frac = (max_ph - y0) / dy if dy != 0 else 0.0
            t_cross = t0 + frac * (t1 - t0)
            return True, round(t_cross, 2), float(max_ph), "MAX"

    return False, None, None, None


def evaluate_on_series(
    model: LinearRegression,
    test_series: list[dict[str, Any]],
    min_ph: float = 6.5,
    max_ph: float = 8.0,
) -> dict[str, Any]:
    """Evalúa MAE/RMSE vs persistencia, falsas alarmas y minutos de anticipación en series no vistas."""
    x_test, y_test = series_to_windows(test_series)
    y_pred = model.predict(x_test)
    y_persist = np.repeat(x_test[:, -1:], 3, axis=1)

    horizons = ("+1min", "+3min", "+5min")
    mae_model = {}
    mae_persistence = {}
    rmse_model = {}
    rmse_persistence = {}

    for idx, label in enumerate(horizons):
        err_m = y_pred[:, idx] - y_test[:, idx]
        err_p = y_persist[:, idx] - y_test[:, idx]
        mae_model[label] = round(float(np.mean(np.abs(err_m))), 4)
        mae_persistence[label] = round(float(np.mean(np.abs(err_p))), 4)
        rmse_model[label] = round(float(np.sqrt(np.mean(err_m ** 2))), 4)
        rmse_persistence[label] = round(float(np.sqrt(np.mean(err_p ** 2))), 4)

    # Falsas alarmas en series estables no vistas
    stable_windows = 0
    false_alarms = 0
    for item in test_series:
        if item["kind"] != "stable":
            continue
        b = item["buckets"]
        for end_idx in range(WINDOW_BUCKETS, len(b)):
            window = np.asarray(b[end_idx - WINDOW_BUCKETS : end_idx], dtype=float).reshape(1, -1)
            obs = float(window[0, -1])
            preds = tuple(float(v) for v in model.predict(window)[0])
            preventive, _, _, _ = find_first_crossing(obs, preds, min_ph=min_ph, max_ph=max_ph)
            stable_windows += 1
            if preventive:
                false_alarms += 1

    # Anticipación en series con deterioro que cruzan [min_ph, max_ph]
    lead_times_min: list[float] = []
    for item in test_series:
        if item["kind"] == "stable":
            continue
        b = item["buckets"]
        cross_idx = next(
            (i for i, v in enumerate(b) if v < min_ph or v > max_ph),
            None,
        )
        if cross_idx is None or cross_idx < WINDOW_BUCKETS:
            continue

        first_alert_idx = None
        for end_idx in range(WINDOW_BUCKETS, cross_idx + 1):
            window = np.asarray(b[end_idx - WINDOW_BUCKETS : end_idx], dtype=float).reshape(1, -1)
            obs = float(window[0, -1])
            preds = tuple(float(v) for v in model.predict(window)[0])
            preventive, _, _, _ = find_first_crossing(obs, preds, min_ph=min_ph, max_ph=max_ph)
            if preventive:
                first_alert_idx = end_idx - 1
                break

        if first_alert_idx is not None:
            lead_sec = (cross_idx - first_alert_idx) * BUCKET_SECONDS
            lead_times_min.append(round(lead_sec / 60.0, 2))

    false_alarm_rate = round(false_alarms / stable_windows, 4) if stable_windows else 0.0
    return {
        "modelVersion": MODEL_VERSION,
        "datasetNote": "Evaluado sobre series sintéticas no vistas (validación de campo pendiente).",
        "testWindows": int(len(x_test)),
        "maeModel": mae_model,
        "maePersistence": mae_persistence,
        "rmseModel": rmse_model,
        "rmsePersistence": rmse_persistence,
        "stableWindowsChecked": stable_windows,
        "falseAlarms": false_alarms,
        "falseAlarmRate": false_alarm_rate,
        "deteriorationSeriesWithLead": len(lead_times_min),
        "meanLeadMinutes": round(float(np.mean(lead_times_min)), 2) if lead_times_min else 0.0,
        "medianLeadMinutes": round(float(np.median(lead_times_min)), 2) if lead_times_min else 0.0,
    }


def train_and_save(
    model_path: Path = MODEL_PATH,
    metrics_path: Path = METRICS_PATH,
    seed: int = 42,
) -> dict[str, Any]:
    train_series, test_series = generate_series_dataset(seed=seed, series_per_kind=30)
    x_train, y_train = series_to_windows(train_series)

    model = LinearRegression()
    model.fit(x_train, y_train)

    metrics = evaluate_on_series(model, test_series)
    metrics["trainWindows"] = int(len(x_train))

    model_path.parent.mkdir(parents=True, exist_ok=True)
    artifact = {
        "model": model,
        "model_version": MODEL_VERSION,
        "bucket_seconds": BUCKET_SECONDS,
        "window_buckets": WINDOW_BUCKETS,
        "horizons_minutes": [1, 3, 5],
        "metrics": metrics,
    }
    joblib.dump(artifact, model_path)
    metrics_path.write_text(json.dumps(metrics, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return metrics


if __name__ == "__main__":
    result = train_and_save()
    print(json.dumps(result, indent=2, ensure_ascii=False))
