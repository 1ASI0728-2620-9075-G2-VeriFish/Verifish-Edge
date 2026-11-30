"""Rangos óptimos de calidad de agua y pesos del ICA (decisión A4: sin oxígeno).

Los valores para trucha arcoíris siguen la arquitectura TF1:
pH 6.5-8.0, temperatura 10-18 °C, turbidez 0-25 NTU, ICA mínimo 40.
"""
from __future__ import annotations

from typing import Any

# Rango óptimo por parámetro. Fuera de estos límites el parámetro pierde
# puntaje de forma proporcional al ancho del rango.
OPTIMAL_RANGES: dict[str, dict[str, float]] = {
    "ph": {"min": 6.5, "max": 8.0},
    "temperature": {"min": 10.0, "max": 18.0},
    "turbidity": {"min": 0.0, "max": 25.0},
}

# Peso de cada parámetro en el índice. Si un parámetro no viene en la
# lectura, su peso se reparte entre los que sí están.
ICA_WEIGHTS: dict[str, float] = {
    "ph": 0.4,
    "temperature": 0.35,
    "turbidity": 0.25,
}

DEFAULT_THRESHOLDS: dict[str, float] = {
    "minPh": 6.5,
    "maxPh": 8.0,
    "minTemperature": 10.0,
    "maxTemperature": 18.0,
    "minTurbidity": 0.0,
    "maxTurbidity": 25.0,
    "minIca": 40.0,
}


def thresholds_to_ica_ranges(thresholds: dict[str, Any] | None) -> dict[str, dict[str, float]]:
    """Convierte los umbrales del contrato v1 al formato esperado por compute_ica."""
    if not isinstance(thresholds, dict):
        return dict(OPTIMAL_RANGES)

    def _pair(min_key: str, max_key: str, default_key: str) -> dict[str, float]:
        base = OPTIMAL_RANGES[default_key]
        try:
            lo = float(thresholds[min_key]) if thresholds.get(min_key) is not None else base["min"]
            hi = float(thresholds[max_key]) if thresholds.get(max_key) is not None else base["max"]
            if hi > lo:
                return {"min": lo, "max": hi}
        except (TypeError, ValueError):
            pass
        return dict(base)

    return {
        "ph": _pair("minPh", "maxPh", "ph"),
        "temperature": _pair("minTemperature", "maxTemperature", "temperature"),
        "turbidity": _pair("minTurbidity", "maxTurbidity", "turbidity"),
    }
