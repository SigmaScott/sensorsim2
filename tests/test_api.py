"""Tests for the REST API (app/api.py) and app wiring (app/main.py).

Uses starlette's sync ``TestClient`` as a context manager so the app lifespan
actually runs (startup + shutdown), with an injected tmp-path
:class:`ConfigStore` and a :class:`FakeMQTT` -- no real broker, and no file
writes outside the store's tmp path.

Assertions on captured publishes use membership/last-element (never exact list
equality) because the SimulationEngine also publishes through the same fake
(publish-on-start), which may land in ``published`` at an indeterminate point
relative to the test's own request.
"""

from __future__ import annotations

import uuid
from pathlib import Path

import aiomqtt
import pytest
from fastapi.testclient import TestClient

from app.config import load_config
from app.main import create_app
from app.store import ConfigStore

# ---------------------------------------------------------------------------
# fakes
# ---------------------------------------------------------------------------


class FakeMQTT:
    """In-memory stand-in for MQTTManager: records publishes, can fail them."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str]] = []
        self.raise_on_publish = False
        self.status = "disconnected"
        self.start_calls = 0
        self.stop_calls = 0

    def start(self) -> None:
        self.start_calls += 1

    async def stop(self) -> None:
        self.stop_calls += 1

    def subscribe(self, callback) -> None:  # noqa: ANN001 - engine/hub may register
        pass

    async def publish(
        self, topic: str, payload_str: str, qos: int = 0, retain: bool = False
    ) -> None:
        if self.raise_on_publish:
            raise aiomqtt.MqttError("broker not connected")
        self.published.append((topic, payload_str))


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def make_client(
    tmp_path: Path, fake: FakeMQTT | None = None
) -> tuple[TestClient, ConfigStore, FakeMQTT]:
    """Build an app on a tmp-path store and the injected fake MQTT manager."""
    store = ConfigStore(tmp_path / "config.yaml")
    if fake is None:
        fake = FakeMQTT()
    app = create_app(store=store, mqtt=fake)
    return TestClient(app), store, fake


def slider(**overrides: object) -> dict[str, object]:
    """A valid slider sensor dict; override fields via keyword args."""
    data: dict[str, object] = {
        "type": "slider",
        "name": "Temp",
        "topic": "room/temp",
        "min": 0.0,
        "max": 40.0,
        "step": 0.1,
        "unit": "C",
        "value": 22.4,
        "interval": 3600.0,
    }
    data.update(overrides)
    return data


def switch(**overrides: object) -> dict[str, object]:
    data: dict[str, object] = {
        "type": "switch",
        "name": "Power",
        "topic": "lab/power",
        "on_payload": "ON",
        "off_payload": "OFF",
        "value": "ON",
        "interval": 3600.0,
    }
    data.update(overrides)
    return data


def byte(**overrides: object) -> dict[str, object]:
    data: dict[str, object] = {
        "type": "byte",
        "name": "Flags",
        "topic": "lab/flags",
        "value": 204,
        "interval": 3600.0,
    }
    data.update(overrides)
    return data


# ---------------------------------------------------------------------------
# CRUD roundtrip + persistence
# ---------------------------------------------------------------------------


def test_crud_roundtrip_persists_to_config_yaml(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    client, _, _ = make_client(tmp_path)

    with client:
        created = client.post("/api/sensors", json=slider())
        assert created.status_code == 201
        body = created.json()
        assert body["type"] == "slider"
        assert body["name"] == "Temp"
        assert body["id"]  # server-generated id present in the 201 body
        sensor_id = body["id"]

        # the persisted file already reflects the create
        assert load_config(path).sensors[0].id == uuid.UUID(sensor_id)

        got = client.get(f"/api/sensors/{sensor_id}")
        assert got.status_code == 200
        assert got.json() == body

        listed = client.get("/api/sensors")
        assert listed.status_code == 200
        assert listed.json() == [body]

        updated = client.put(f"/api/sensors/{sensor_id}", json={"name": "Temp2", "interval": 5.0})
        assert updated.status_code == 200
        assert updated.json()["name"] == "Temp2"
        assert updated.json()["interval"] == 5.0
        assert updated.json()["id"] == sensor_id  # id immutable across patch
        assert load_config(path).sensors[0].name == "Temp2"

        deleted = client.delete(f"/api/sensors/{sensor_id}")
        assert deleted.status_code == 204
        assert deleted.content == b""  # 204 carries no body

        assert client.get(f"/api/sensors/{sensor_id}").status_code == 404

    reloaded = load_config(path)
    assert reloaded.sensors == []  # delete persisted to the file


def test_get_put_delete_unknown_id_returns_404(tmp_path: Path) -> None:
    client, _, _ = make_client(tmp_path)
    missing = str(uuid.uuid4())

    with client:
        assert client.get(f"/api/sensors/{missing}").status_code == 404
        assert client.put(f"/api/sensors/{missing}", json={"name": "x"}).status_code == 404
        assert client.delete(f"/api/sensors/{missing}").status_code == 404
        assert client.post(f"/api/sensors/{missing}/publish").status_code == 404


def test_invalid_sensor_payload_returns_422_with_0_1(tmp_path: Path) -> None:
    client, _, _ = make_client(tmp_path)

    with client:
        resp = client.post("/api/sensors", json=slider(interval=0))
        assert resp.status_code == 422
        assert "0.1" in resp.json()["detail"]


def test_put_invalid_patch_returns_422_with_0_1(tmp_path: Path) -> None:
    client, _, _ = make_client(tmp_path)

    with client:
        created = client.post("/api/sensors", json=slider()).json()
        resp = client.put(f"/api/sensors/{created['id']}", json={"interval": 0})
        assert resp.status_code == 422
        assert "0.1" in resp.json()["detail"]


# ---------------------------------------------------------------------------
# broker config
# ---------------------------------------------------------------------------


def test_broker_get_and_put(tmp_path: Path) -> None:
    client, _, _ = make_client(tmp_path)

    with client:
        initial = client.get("/api/broker")
        assert initial.status_code == 200
        assert initial.json()["host"] == "localhost"
        assert initial.json()["port"] == 1883

        updated = client.put("/api/broker", json={"host": "mqtt.example.com", "port": 8883})
        assert updated.status_code == 200
        assert updated.json()["host"] == "mqtt.example.com"
        assert updated.json()["port"] == 8883
        assert load_config(tmp_path / "config.yaml").broker.host == "mqtt.example.com"

        invalid = client.put("/api/broker", json={"port": 0})
        assert invalid.status_code == 422


# ---------------------------------------------------------------------------
# sensor ordering
# ---------------------------------------------------------------------------


def test_reorder_sensors_returns_200_and_persists(tmp_path: Path) -> None:
    client, _, _ = make_client(tmp_path)

    with client:
        a = client.post("/api/sensors", json=slider(name="A", topic="a/x")).json()
        b = client.post("/api/sensors", json=slider(name="B", topic="b/x")).json()
        c = client.post("/api/sensors", json=slider(name="C", topic="c/x")).json()

        resp = client.put("/api/sensors/order", json={"ids": [c["id"], a["id"], b["id"]]})
        assert resp.status_code == 200
        assert [s["id"] for s in resp.json()] == [c["id"], a["id"], b["id"]]

        reloaded = load_config(tmp_path / "config.yaml")
        assert [s.id for s in reloaded.sensors] == [
            uuid.UUID(c["id"]),
            uuid.UUID(a["id"]),
            uuid.UUID(b["id"]),
        ]

        listed = client.get("/api/sensors")
        assert [s["id"] for s in listed.json()] == [c["id"], a["id"], b["id"]]


def test_reorder_sensors_bad_ids_returns_422(tmp_path: Path) -> None:
    client, _, _ = make_client(tmp_path)

    with client:
        a = client.post("/api/sensors", json=slider()).json()
        b = client.post("/api/sensors", json=slider()).json()
        bad_bodies = [
            {"ids": [a["id"]]},                 # missing one
            {"ids": [a["id"], a["id"]]},        # duplicate
            {"ids": [a["id"], "not-a-uuid"]},   # malformed
            {"ids": [a["id"], str(uuid.uuid4())]},  # unknown
            {"ids": "nope"},                    # not a list
            {},                                 # missing key
        ]

        for body in bad_bodies:
            assert client.put("/api/sensors/order", json=body).status_code == 422

        listed = client.get("/api/sensors").json()
        assert [s["id"] for s in listed] == [a["id"], b["id"]]  # order unchanged


# ---------------------------------------------------------------------------
# state snapshot
# ---------------------------------------------------------------------------


def test_state_snapshot_includes_broker_status(tmp_path: Path) -> None:
    client, _, fake = make_client(tmp_path)
    fake.status = "connected"

    with client:
        created = client.post("/api/sensors", json=switch()).json()
        state = client.get("/api/state")
        assert state.status_code == 200
        data = state.json()
        assert data["broker"]["host"] == "localhost"
        assert data["broker"]["status"] == "connected"
        assert data["sensors"] == [created]


def test_state_snapshot_reflects_broker_edit(tmp_path: Path) -> None:
    client, _, fake = make_client(tmp_path)

    with client:
        client.put("/api/broker", json={"host": "broker.internal"})
        data = client.get("/api/state").json()
        assert data["broker"]["host"] == "broker.internal"
        assert data["broker"]["status"] == fake.status


# ---------------------------------------------------------------------------
# manual publish
# ---------------------------------------------------------------------------


def test_publish_returns_200_with_payload_echo(tmp_path: Path) -> None:
    client, _, fake = make_client(tmp_path)

    with client:
        created = client.post("/api/sensors", json=slider()).json()
        resp = client.post(f"/api/sensors/{created['id']}/publish")
        assert resp.status_code == 200
        assert resp.json() == {
            "sensor_id": created["id"],
            "topic": "room/temp",
            "payload": "22.4",
        }
        # the manual publish definitely landed; the engine's publish-on-start
        # may have appended the same tuple before or after it.
        assert ("room/temp", "22.4") in fake.published
        assert fake.published[-1] == ("room/temp", "22.4")


def test_publish_payloads_per_sensor_type_and_template(tmp_path: Path) -> None:
    client, _, fake = make_client(tmp_path)
    templated = {
        **slider(),
        "name": "Templated",
        "topic": "lab/templated",
        "min": 0.0,
        "max": 100.0,
        "step": 0.5,
        "value": 22.5,
        "payload_mode": "template",
        "template": '{"temp": {{value}}, "unit": "C"}',
    }

    with client:
        sensors = {
            "slider": client.post("/api/sensors", json=slider()).json(),
            "switch": client.post("/api/sensors", json=switch()).json(),
            "byte": client.post("/api/sensors", json=byte()).json(),
            "template": client.post("/api/sensors", json=templated).json(),
        }
        expected = {
            "slider": ("room/temp", "22.4"),
            "switch": ("lab/power", "ON"),
            "byte": ("lab/flags", "204"),
            "template": ("lab/templated", '{"temp": 22.5, "unit": "C"}'),
        }
        for kind, (topic, payload) in expected.items():
            sensor_id = sensors[kind]["id"]
            resp = client.post(f"/api/sensors/{sensor_id}/publish")
            assert resp.status_code == 200
            assert resp.json() == {"sensor_id": sensor_id, "topic": topic, "payload": payload}
            assert (topic, payload) in fake.published
            assert fake.published[-1] == (topic, payload)


def test_publish_disabled_sensor_returns_409(tmp_path: Path) -> None:
    client, _, fake = make_client(tmp_path)

    with client:
        created = client.post("/api/sensors", json=switch(enabled=False)).json()
        resp = client.post(f"/api/sensors/{created['id']}/publish")
        assert resp.status_code == 409
        assert fake.published == []  # disabled sensor publishes nothing


def test_publish_returns_503_when_broker_down(tmp_path: Path) -> None:
    client, _, fake = make_client(tmp_path)

    with client:
        created = client.post("/api/sensors", json=switch()).json()
        fake.raise_on_publish = True
        resp = client.post(f"/api/sensors/{created['id']}/publish")
        assert resp.status_code == 503


# ---------------------------------------------------------------------------
# lifecycle (lifespan correctness)
# ---------------------------------------------------------------------------


def test_lifespan_runs_startup_and_shutdown(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    fake = FakeMQTT()
    client, _, _ = make_client(tmp_path, fake)

    assert path.exists()  # store constructor created the config file in tmp
    assert fake.start_calls == 0  # nothing started before lifespan
    with client:
        assert fake.start_calls == 1  # manager started on startup
        assert fake.stop_calls == 0
    assert fake.stop_calls == 1  # manager stopped on shutdown


def test_lifespan_shutdown_called_even_with_failing_publish(tmp_path: Path) -> None:
    fake = FakeMQTT()
    fake.raise_on_publish = True
    client, _, _ = make_client(tmp_path, fake)

    with client:
        created = client.post("/api/sensors", json=switch()).json()
        assert client.post(f"/api/sensors/{created['id']}/publish").status_code == 503
        assert fake.stop_calls == 0
    assert fake.stop_calls == 1
