from __future__ import annotations

import statistics
from typing import Any

import numpy as np

SAMPLE_SECONDS = 5
BUCKET_SECONDS = 15
WINDOW_BUCKETS = 20
HORIZON_BUCKETS = (4, 12, 20)  # +1, +3, +5 min (en cubetas de 15 s)


def resample_15s_medians(
    samples: list[tuple[float, float]],
    bucket_seconds: int = BUCKET_SECONDS,
) -> list[float]:
    """Remuestrea pares (timestamp_s, ph) en cubetas de medianas de 15 s ordenadas."""
    if not samples:
        return []
    ordered = sorted(samples, key=lambda item: item[0])
    start_ts = ordered[0][0]
    buckets: dict[int, list[float]] = {}
    for ts, ph in ordered:
        idx = int((ts - start_ts) // bucket_seconds)
        buckets.setdefault(idx, []).append(float(ph))

    if not buckets:
        return []
    max_idx = max(buckets.keys())
    series: list[float] = []
    last_val = float(statistics.median(buckets[0]))
    for idx in range(max_idx + 1):
        vals = buckets.get(idx)
        if vals:
            last_val = float(statistics.median(vals))
        series.append(round(last_val, 4))
    return series


def _simulate_series(
    kind: str,
    rng: np.random.Generator,
    duration_minutes: int = 20,
) -> dict[str, Any]:
    total_steps = (duration_minutes * 60) // SAMPLE_SECONDS
    timestamps = np.arange(total_steps, dtype=float) * SAMPLE_SECONDS
    t_min = timestamps / 60.0

    if kind == "stable":
        base = rng.uniform(6.8, 7.6)
        drift = rng.uniform(-0.004, 0.004) * t_min
        raw_ph = base + drift
    elif kind == "linear_drop":
        base = rng.uniform(7.1, 7.7)
        slope = rng.uniform(0.05, 0.14)
        raw_ph = base - slope * t_min
    elif kind == "nonlinear_drop":
        base = rng.uniform(7.2, 7.8)
        a = rng.uniform(0.02, 0.06)
        b = rng.uniform(0.004, 0.010)
        raw_ph = base - a * t_min - b * (t_min ** 2)
    elif kind == "linear_rise":
        base = rng.uniform(6.8, 7.4)
        slope = rng.uniform(0.05, 0.14)
        raw_ph = base + slope * t_min
    elif kind == "nonlinear_rise":
        base = rng.uniform(6.8, 7.3)
        a = rng.uniform(0.02, 0.06)
        b = rng.uniform(0.004, 0.010)
        raw_ph = base + a * t_min + b * (t_min ** 2)
    else:
        raise ValueError(f"Escenario desconocido: {kind}")

    noise = rng.normal(0.0, 0.025, size=total_steps)
    ph = np.clip(raw_ph + noise, 4.5, 9.8)
    samples = list(zip(timestamps.tolist(), ph.tolist()))
    buckets = resample_15s_medians(samples)
    return {"kind": kind, "buckets": buckets}


def generate_series_dataset(
    seed: int = 42,
    series_per_kind: int = 24,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Genera series completas separadas en train (70%) y test no visto (30%)."""
    rng = np.random.default_rng(seed)
    kinds = ("stable", "linear_drop", "nonlinear_drop", "linear_rise", "nonlinear_rise")
    train_series: list[dict[str, Any]] = []
    test_series: list[dict[str, Any]] = []

    n_train = int(series_per_kind * 0.7)
    for kind in kinds:
        for idx in range(series_per_kind):
            item = _simulate_series(kind, rng)
            if idx < n_train:
                train_series.append(item)
            else:
                test_series.append(item)

    return train_series, test_series


def series_to_windows(series_list: list[dict[str, Any]]) -> tuple[np.ndarray, np.ndarray]:
    """Convierte series remuestreadas a ventanas (X: 20 cubetas, y: +1/+3/+5 min)."""
    xs: list[list[float]] = []
    ys: list[list[float]] = []
    max_horizon = max(HORIZON_BUCKETS)

    for item in series_list:
        b = item["buckets"]
        for end_idx in range(WINDOW_BUCKETS, len(b) - max_horizon):
            window = b[end_idx - WINDOW_BUCKETS : end_idx]
            target = [b[end_idx - 1 + h] for h in HORIZON_BUCKETS]
            xs.append(window)
            ys.append(target)

    return np.asarray(xs, dtype=float), np.asarray(ys, dtype=float)
