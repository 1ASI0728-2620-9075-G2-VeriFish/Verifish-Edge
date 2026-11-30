from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from edge_processor import EdgeRuntime, create_app
from mock_backend import create_mock_app
from ph_forecaster import PhForecaster
from ph_model.generate_dataset import generate_series_dataset, series_to_windows
from ph_model.train_model import MODEL_PATH, evaluate_on_series, train_and_save
from sync_client import BackendClient
from tests.test_edge_sync_and_local_actions import FakeRedis, FlaskClientSession
from virtual_device import VirtualDevice


def _iso(base: datetime, sec: int) -> str:
    return (base + timedelta(seconds=sec)).strftime("%Y-%m-%dT%H:%M:%SZ")


def test_reproducible_training_beats_persistence_baseline(tmp_path):
    model_file = tmp_path / "ph_lr.joblib"
    metrics_file = tmp_path / "metrics.json"
    metrics = train_and_save(model_path=model_file, metrics_path=metrics_file, seed=42)

    for h in ("+1min", "+3min", "+5min"):
        assert metrics["maeModel"][h] < metrics["maePersistence"][h]
    assert metrics["falseAlarmRate"] <= 0.02
    assert metrics["meanLeadMinutes"] > 1.0


def test_insufficient_data_returns_none_and_does_not_send():
    fc = PhForecaster(artifact_path=MODEL_PATH, min_buckets=6)
    base = datetime(2026, 11, 30, 15, 0, 0, tzinfo=timezone.utc)
    sent = []

    class DummyClient:
        def post_forecast(self, payload):
            sent.append(payload)
            return type("R", (), {"status_code": 201})()

    for i in range(4):
        res = fc.process_reading(1, "YAKU-EDGE-001", _iso(base, i * 15), 7.2, backend_client=DummyClient())
        assert res is None
    assert sent == []


def test_progressive_drop_triggers_preventive_before_threshold_breach():
    fc = PhForecaster(artifact_path=MODEL_PATH, min_buckets=6)
    base = datetime(2026, 11, 30, 15, 0, 0, tzinfo=timezone.utc)
    sent = []

    class DummyClient:
        def post_forecast(self, payload):
            sent.append(payload)
            return type("R", (), {"status_code": 201})()

    # Serie con caída progresiva desde 7.35 hasta 6.72 (todavía dentro de [6.5, 8.0])
    ph_values = [7.35, 7.28, 7.20, 7.12, 7.03, 6.94, 6.85, 6.76, 6.68]
    results = []
    for idx, ph in enumerate(ph_values):
        res = fc.process_reading(
            pond_id=1,
            device_id="YAKU-EDGE-001",
            measured_at=_iso(base, idx * 15),
            observed_ph=ph,
            backend_client=DummyClient(),
        )
        if res is not None:
            results.append(res)

    assert any(r["preventive"] is True for r in results)
    prev = next(r for r in results if r["preventive"] is True)
    assert prev["observedPh"] >= 6.5
    assert prev["limit"] == 6.5
    assert prev["limitType"] == "MIN"
    assert prev["predictedPh"] == 6.5
    assert prev["targetAt"] is not None
    assert prev["modelVersion"] == "ph-lr-1"
    # El primer riesgo debe enviarse de inmediato al backend aunque no hayan pasado 60 s
    assert any(s["preventive"] is True for s in sent)


def test_progressive_rise_triggers_max_preventive():
    fc = PhForecaster(artifact_path=MODEL_PATH, min_buckets=6)
    base = datetime(2026, 11, 30, 15, 0, 0, tzinfo=timezone.utc)
    ph_values = [7.15, 7.25, 7.35, 7.45, 7.55, 7.65, 7.75, 7.82]
    last = None
    for idx, ph in enumerate(ph_values):
        last = fc.process_reading(1, "YAKU-EDGE-001", _iso(base, idx * 15), ph)
    assert last is not None
    assert last["preventive"] is True
    assert last["limit"] == 8.0
    assert last["limitType"] == "MAX"


def test_stable_series_has_no_preventive_alert_and_respects_60s_rate_limit():
    fc = PhForecaster(artifact_path=MODEL_PATH, min_buckets=6, min_send_interval_seconds=60.0)
    base = datetime(2026, 11, 30, 15, 0, 0, tzinfo=timezone.utc)
    sent = []

    class DummyClient:
        def post_forecast(self, payload):
            sent.append(payload)
            return type("R", (), {"status_code": 201})()

    for idx in range(12):
        res = fc.process_reading(
            1,
            "YAKU-EDGE-001",
            _iso(base, idx * 15),
            7.2 + (0.01 if idx % 2 == 0 else -0.01),
            backend_client=DummyClient(),
        )
        if res is not None:
            assert res["preventive"] is False
            assert res["targetAt"] is None
            assert res["limit"] is None
            assert res["limitType"] is None

    # 12 * 15s = 165s; primer envío en t=75s (idx=5), segundo >= 135s (idx=9) -> <= 3 envíos
    assert 1 <= len(sent) <= 3


def test_already_out_of_range_ph_does_not_emit_preventive_and_care_resets_window():
    fc = PhForecaster(artifact_path=MODEL_PATH, min_buckets=6)
    base = datetime(2026, 11, 30, 15, 0, 0, tzinfo=timezone.utc)
    for idx, ph in enumerate([6.9, 6.8, 6.7, 6.6, 6.55, 6.42]):
        last = fc.process_reading(1, "YAKU-EDGE-001", _iso(base, idx * 15), ph, last_care_at=None)
    assert last is not None
    assert last["observedPh"] == 6.42
    assert last["preventive"] is False

    # Al cambiar lastCareAt (mantenimiento), la ventana se reinicia y vuelve a requerir min_buckets
    after_care = fc.process_reading(
        1,
        "YAKU-EDGE-001",
        _iso(base, 100),
        7.2,
        last_care_at="2026-11-30T15:01:35Z",
    )
    assert after_care is None


def test_forecaster_failure_never_breaks_edge_monitoring():
    mock_app = create_mock_app()
    mock_app.config["TESTING"] = True
    mock_tc = mock_app.test_client()

    class BrokenForecaster:
        def process_reading(self, **kwargs):
            raise RuntimeError("Fallo simulado del modelo")

    runtime = EdgeRuntime(
        redis_client=FakeRedis(),
        backend_client=BackendClient(
            api_base_url="http://mock",
            api_ingest_url="http://mock/api/v1/telemetry/manual-ingest",
            farm_id="1",
            farm_token="dev-farm-token-1234",
            session=FlaskClientSession(mock_tc),
        ),
        forecaster=BrokenForecaster(),
    )
    edge_tc = create_app(runtime).test_client()

    resp = edge_tc.post(
        "/ingest",
        json={"deviceId": "YAKU-EDGE-001", "ph": 5.8, "temperature": 14.0, "turbidity": 3.0},
    )
    assert resp.status_code == 200
    body = resp.get_json()
    assert body["forecast"] is None
    assert body["localPumps"]["1"] is True
    assert runtime.sync_once()[0] == "success"


def test_virtual_device_ph_drop_and_rise_trigger_preventive_before_breach():
    base = datetime(2026, 11, 30, 15, 0, 0, tzinfo=timezone.utc)

    # Caída progresiva desde 7.20 cada 5s (paso -0.015)
    fc_drop = PhForecaster(artifact_path=MODEL_PATH, min_buckets=6)
    dev_drop = VirtualDevice("YAKU-EDGE-001", pond_id=1, ph=7.2, noise=0.0, scenario="ph_drop")
    drop_hits = []
    for step in range(40):
        payload = dev_drop.next_payload()
        res = fc_drop.process_reading(1, "YAKU-EDGE-001", _iso(base, step * 5), payload["ph"])
        if res is not None and res["preventive"]:
            drop_hits.append(res)
            break
    assert drop_hits, "ph_drop debería emitir preventivo antes de cruzar 6.5"
    assert drop_hits[0]["limitType"] == "MIN"
    assert drop_hits[0]["observedPh"] >= 6.5

    # Subida progresiva desde 7.20 cada 5s (paso +0.015)
    fc_rise = PhForecaster(artifact_path=MODEL_PATH, min_buckets=6)
    dev_rise = VirtualDevice("YAKU-EDGE-002", pond_id=2, ph=7.2, noise=0.0, scenario="ph_rise")
    rise_hits = []
    for step in range(55):
        payload = dev_rise.next_payload()
        res = fc_rise.process_reading(2, "YAKU-EDGE-002", _iso(base, step * 5), payload["ph"])
        if res is not None and res["preventive"]:
            rise_hits.append(res)
            break
    assert rise_hits, "ph_rise debería emitir preventivo antes de cruzar 8.0"
    assert rise_hits[0]["limitType"] == "MAX"
    assert rise_hits[0]["observedPh"] <= 8.0


def test_care_update_clears_stale_forecast_in_status():
    mock_app = create_mock_app()
    mock_app.config["TESTING"] = True
    mock_tc = mock_app.test_client()

    runtime = EdgeRuntime(
        redis_client=FakeRedis(),
        backend_client=BackendClient(
            api_base_url="http://mock",
            api_ingest_url="http://mock/api/v1/telemetry/manual-ingest",
            farm_id="1",
            farm_token="dev-farm-token-1234",
            session=FlaskClientSession(mock_tc),
        ),
        forecaster=PhForecaster(artifact_path=MODEL_PATH, min_buckets=6),
    )
    edge_tc = create_app(runtime).test_client()
    assert runtime.poll_config_once() is True

    base = datetime(2026, 11, 30, 15, 0, 0, tzinfo=timezone.utc)
    for idx, ph in enumerate([7.35, 7.28, 7.20, 7.12, 7.03, 6.94, 6.85]):
        edge_tc.post(
            "/ingest",
            json={"deviceId": "YAKU-EDGE-001", "pondId": 1, "ph": ph, "temperature": 14.0, "turbidity": 3.0, "measuredAt": _iso(base, idx * 15)},
        )

    assert "1" in edge_tc.get("/status").get_json()["forecasts"]

    mock_tc.put("/mock/config", json={"farmId": 1, "pondId": 1, "lastCareAt": "2026-11-30T15:02:00Z"})
    assert runtime.poll_config_once() is True
    assert "1" not in edge_tc.get("/status").get_json()["forecasts"]
