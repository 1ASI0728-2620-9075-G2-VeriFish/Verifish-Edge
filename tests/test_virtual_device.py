from __future__ import annotations

import random

from virtual_device import VirtualDevice, VirtualDeviceManager, create_panel_app


def test_scenarios_and_missing_sensor():
    dev = VirtualDevice("YAKU-EDGE-001", pond_id=1, noise=0.0, rng=random.Random(1))

    stable = dev.next_payload()
    assert stable["deviceId"] == "YAKU-EDGE-001"
    assert stable["ph"] == 7.2
    assert "temperature" in stable
    assert "turbidity" in stable
    assert stable["measuredAt"].endswith("Z")

    dev.update_settings({"scenario": "ph_drop"})
    drop1 = dev.next_payload()
    drop2 = dev.next_payload()
    assert drop2["ph"] < drop1["ph"]

    dev.update_settings({"scenario": "ph_rise", "ph": 7.4})
    rise1 = dev.next_payload()
    rise2 = dev.next_payload()
    assert rise2["ph"] > rise1["ph"]

    dev.update_settings({"scenario": "isolated_spike"})
    spike = dev.next_payload()
    assert spike["ph"] == 11.2
    assert dev.scenario == "stable"

    dev.update_settings({"scenario": "out_of_range"})
    oor = dev.next_payload()
    assert oor["ph"] == 5.9
    assert oor["turbidity"] == 31.0

    dev.update_settings({"scenario": "missing_sensor"})
    missing = dev.next_payload()
    assert "temperature" not in missing
    assert "turbidity" not in missing
    assert "ph" in missing


def test_maintenance_resets_water_and_pumps():
    dev = VirtualDevice("YAKU-EDGE-001", pond_id=1, noise=0.0)
    dev.update_settings({"scenario": "out_of_range"})
    dev.next_payload()
    dev.apply_command("PUMP1_ON", source="local_threshold")
    assert dev.pumps[1] is True

    dev.maintenance()
    assert dev.ph == 7.2
    assert dev.temperature == 14.0
    assert dev.turbidity == 3.5
    assert dev.scenario == "stable"
    assert dev.pumps == {1: False, 2: False}


def test_process_legacy_and_json_edge_responses():
    dev = VirtualDevice("YAKU-EDGE-001", pond_id=1)
    dev.process_edge_response(200, "CFG:18.0,25.0,PUMP1_ON\n")
    assert dev.pumps[1] is True

    # Activa bomba 1 por local_threshold y luego la apaga al volver al rango,
    # pero mantiene bomba 2 encendida por orden remota.
    dev.process_edge_response(
        200,
        "",
        json_body={
            "status": "ok",
            "ica": 88.5,
            "commands": [{"command": "PUMP2_ON", "source": "remote"}],
            "localPumps": {"1": True, "2": False},
        },
    )
    assert dev.last_ica == 88.5
    assert dev.pumps[1] is True
    assert dev.pumps[2] is True

    # Siguientes lecturas con localPumps False apagan bomba 1 (local_threshold),
    # pero preservan bomba 2 (remote) y no spamean el log de comandos.
    log_before = len(dev.command_log)
    dev.process_edge_response(200, "", json_body={"status": "ok", "ica": 98.0, "commands": [], "localPumps": {"1": False, "2": False}})
    assert dev.pumps[1] is False
    assert dev.pumps[2] is True
    assert dev.pump_sources[2] == "remote"

    log_after_first = len(dev.command_log)
    dev.process_edge_response(200, "", json_body={"status": "ok", "ica": 98.0, "commands": [], "localPumps": {"1": False, "2": False}})
    assert len(dev.command_log) == log_after_first
    assert log_after_first == log_before + 1


def test_set_offline_false_restores_offline_scenario_to_stable():
    dev = VirtualDevice("YAKU-EDGE-001", pond_id=1, scenario="offline")
    mgr = VirtualDeviceManager(edge_url="http://127.0.0.1:9/ingest", devices=[dev])
    mgr.offline = True
    mgr.set_offline(False)
    assert mgr.offline is False
    assert dev.scenario == "stable"


def test_panel_api_endpoints_manage_two_devices_and_send(monkeypatch):
    sent_payloads = []

    class FakeResp:
        status_code = 200
        text = '{"status":"ok","ica":96.0}'

        def json(self):
            return {"status": "ok", "ica": 96.0, "commands": []}

    def fake_post(url, json=None, timeout=5):
        sent_payloads.append((url, json))
        return FakeResp()

    def fake_get(url, timeout=2):
        class ErrResp:
            status_code = 404
        return ErrResp()

    monkeypatch.setattr("virtual_device.requests.post", fake_post)
    monkeypatch.setattr("virtual_device.requests.get", fake_get)

    mgr = VirtualDeviceManager(
        edge_url="http://edge-processor:5000/ingest",
        devices=[VirtualDevice("YAKU-EDGE-001", 1, noise=0.0), VirtualDevice("YAKU-EDGE-002", 2, noise=0.0)],
    )
    app = create_panel_app(mgr)
    app.config["TESTING"] = True
    client = app.test_client()

    page = client.get("/")
    assert page.status_code == 200
    assert b"YakuControl Edge" in page.data
    assert b"auth-pill" in page.data
    assert b"authPaused" in page.data

    state = client.get("/api/state").get_json()
    assert len(state["devices"]) == 2

    upd = client.post("/api/devices/YAKU-EDGE-002/config", json={"scenario": "ph_drop", "noise": 0.0})
    assert upd.status_code == 200
    assert upd.get_json()["scenario"] == "ph_drop"

    send = client.post("/api/devices/YAKU-EDGE-002/send")
    assert send.status_code == 200
    assert len(sent_payloads) == 1
    assert sent_payloads[0][0] == "http://edge-processor:5000/ingest"
    assert sent_payloads[0][1]["deviceId"] == "YAKU-EDGE-002"

    maint = client.post("/api/devices/YAKU-EDGE-002/maintenance", json={"notifyMock": False})
    assert maint.status_code == 200
    assert maint.get_json()["device"]["scenario"] == "stable"
