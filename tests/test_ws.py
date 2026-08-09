"""Tests for the WebSocket hub (app/hub.py) and endpoint (app/ws.py).

Uses starlette's sync ``TestClient`` with ``websocket_connect`` — httpx's
``ASGITransport`` cannot do websockets, so it is never used here. The app runs
with an injected tmp-path :class:`ConfigStore` and a :class:`FakeMQTT` (same
pattern as test_api.py) so no real broker or repo config file is involved.

The engine starts per-sensor publish tasks on store notification; tests use the
empty default config and assert on websocket messages rather than the captured
publish list, so engine publishes never race the assertions.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Callable
from pathlib import Path

import aiomqtt
from fastapi.testclient import TestClient

from app.hub import Hub
from app.main import create_app
from app.store import ConfigStore

# ---------------------------------------------------------------------------
# fakes
# ---------------------------------------------------------------------------


class FakeMQTT:
    """In-memory stand-in for MQTTManager: records publishes and status cbs."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str]] = []
        self.raise_on_publish = False
        self.status = "disconnected"
        self.start_calls = 0
        self.stop_calls = 0
        self.status_callbacks: list[Callable[[str], None]] = []

    def start(self) -> None:
        self.start_calls += 1

    async def stop(self) -> None:
        self.stop_calls += 1

    def subscribe(self, callback: Callable[[str], None]) -> None:
        self.status_callbacks.append(callback)

    async def publish(
        self, topic: str, payload_str: str, qos: int = 0, retain: bool = False
    ) -> None:
        if self.raise_on_publish:
            raise aiomqtt.MqttError("broker not connected")
        self.published.append((topic, payload_str))

    def emit_status(self, status: str) -> None:
        """Simulate the real manager calling its subscribers with ``status``."""
        self.status = status
        for callback in self.status_callbacks:
            callback(status)


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def make_client(
    tmp_path: Path, hub: Hub | None = None
) -> tuple[TestClient, ConfigStore, FakeMQTT]:
    """Build an app on a tmp-path store, fake MQTT and (optionally) a hub."""
    store = ConfigStore(tmp_path / "config.yaml")
    fake = FakeMQTT()
    app = create_app(store=store, mqtt=fake, hub=hub)
    return TestClient(app), store, fake


def slider(**overrides: object) -> dict[str, object]:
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


def _collect_until(
    websocket, predicate: Callable[[dict], bool], *, limit: int = 20
) -> list[dict]:
    """Receive messages until ``predicate`` holds, returning everything read."""
    received: list[dict] = []
    for _ in range(limit):
        message = websocket.receive_json()
        received.append(message)
        if predicate(message):
            return received
    raise AssertionError(f"no message satisfied the predicate within {limit} frames")


def _wait_for(websocket, event_type: str, *, limit: int = 20) -> dict:
    return _collect_until(websocket, lambda m: m["type"] == event_type, limit=limit)[-1]


def _set_value(websocket, sensor_id: str, value: object, request_id: str) -> None:
    websocket.send_text(
        json.dumps(
            {"type": "set_value", "sensor_id": sensor_id, "value": value, "request_id": request_id}
        )
    )


# ---------------------------------------------------------------------------
# snapshot-on-connect
# ---------------------------------------------------------------------------


def test_snapshot_is_first_message_on_connect(tmp_path: Path) -> None:
    client, _, _ = make_client(tmp_path)

    with client:
        with client.websocket_connect("/ws") as websocket:
            assert websocket.receive_json()["type"] == "snapshot"


def test_snapshot_mirrors_store_state(tmp_path: Path) -> None:
    client, _, fake = make_client(tmp_path)
    fake.status = "connected"

    with client:
        created = client.post("/api/sensors", json=slider()).json()
        with client.websocket_connect("/ws") as websocket:
            snapshot = websocket.receive_json()
            assert snapshot["type"] == "snapshot"
            assert snapshot["broker"]["host"] == "localhost"
            assert snapshot["broker"]["status"] == "connected"
            assert snapshot["sensors"] == [created]
            assert snapshot["mqtt_status"] == "connected"


# ---------------------------------------------------------------------------
# store-driven deltas
# ---------------------------------------------------------------------------


def test_sensor_added_delta_via_rest(tmp_path: Path) -> None:
    client, _, _ = make_client(tmp_path)

    with client:
        with client.websocket_connect("/ws") as websocket:
            assert websocket.receive_json()["type"] == "snapshot"
            created = client.post("/api/sensors", json=slider()).json()
            assert _wait_for(websocket, "sensor_added")["sensor"] == created


def test_sensor_updated_delta_via_rest(tmp_path: Path) -> None:
    client, _, _ = make_client(tmp_path)

    with client:
        created = client.post("/api/sensors", json=slider()).json()
        with client.websocket_connect("/ws") as websocket:
            assert websocket.receive_json()["type"] == "snapshot"
            resp = client.put(f"/api/sensors/{created['id']}", json={"name": "Temp2"})
            assert resp.status_code == 200
            delta = _wait_for(websocket, "sensor_updated")
            assert delta["sensor"]["id"] == created["id"]
            assert delta["sensor"]["name"] == "Temp2"


def test_sensor_deleted_delta_via_rest(tmp_path: Path) -> None:
    client, _, _ = make_client(tmp_path)

    with client:
        created = client.post("/api/sensors", json=slider()).json()
        with client.websocket_connect("/ws") as websocket:
            assert websocket.receive_json()["type"] == "snapshot"
            assert client.delete(f"/api/sensors/{created['id']}").status_code == 204
            delta = _wait_for(websocket, "sensor_deleted")
            assert delta["sensor_id"] == created["id"]


def test_sensor_reordered_delta_via_rest(tmp_path: Path) -> None:
    client, _, _ = make_client(tmp_path)

    with client:
        a = client.post("/api/sensors", json=slider(name="A", topic="a/x")).json()
        b = client.post("/api/sensors", json=slider(name="B", topic="b/x")).json()
        with client.websocket_connect("/ws") as websocket:
            assert websocket.receive_json()["type"] == "snapshot"
            resp = client.put("/api/sensors/order", json={"ids": [b["id"], a["id"]]})
            assert resp.status_code == 200
            delta = _wait_for(websocket, "sensors_reordered")
            assert delta["ids"] == [b["id"], a["id"]]


# ---------------------------------------------------------------------------
# set_value command path
# ---------------------------------------------------------------------------


def test_set_value_broadcasts_sensor_state_and_publish_ack(tmp_path: Path) -> None:
    client, _, fake = make_client(tmp_path)
    fake.status = "connected"

    with client:
        created = client.post("/api/sensors", json=slider()).json()
        with client.websocket_connect("/ws") as websocket:
            assert websocket.receive_json()["type"] == "snapshot"
            _set_value(websocket, created["id"], 25.5, "req-1")
            received = _collect_until(
                websocket,
                lambda m: m["type"] == "publish_ack" and m.get("request_id") == "req-1",
            )
            state = next(m for m in received if m["type"] == "sensor_state")
            assert state["request_id"] == "req-1"
            assert state["sensor"]["id"] == created["id"]
            assert state["sensor"]["value"] == 25.5
            assert received[-1]["request_id"] == "req-1"


def test_set_value_broadcasts_publish_failure_when_disconnected(tmp_path: Path) -> None:
    client, _, _ = make_client(tmp_path)  # FakeMQTT status stays "disconnected"

    with client:
        created = client.post("/api/sensors", json=slider()).json()
        with client.websocket_connect("/ws") as websocket:
            assert websocket.receive_json()["type"] == "snapshot"
            _set_value(websocket, created["id"], 5.0, "req-fail")
            received = _collect_until(
                websocket,
                lambda m: m["type"] == "publish_failure" and m.get("request_id") == "req-fail",
            )
            assert received[-1]["request_id"] == "req-fail"
            assert all(m["type"] != "publish_ack" for m in received)


def test_set_value_unknown_sensor_is_ignored(tmp_path: Path) -> None:
    client, _, fake = make_client(tmp_path)
    fake.status = "connected"

    with client:
        created = client.post("/api/sensors", json=slider()).json()
        with client.websocket_connect("/ws") as websocket:
            assert websocket.receive_json()["type"] == "snapshot"
            _set_value(websocket, str(uuid.uuid4()), 1.0, "r-unknown")
            _set_value(websocket, created["id"], 25.0, "r-known")
            received = _collect_until(
                websocket,
                lambda m: m["type"] == "publish_ack" and m.get("request_id") == "r-known",
            )
            assert all(m.get("request_id") != "r-unknown" for m in received)
            assert received[-1]["type"] == "publish_ack"


def test_set_value_invalid_value_is_ignored(tmp_path: Path) -> None:
    client, _, fake = make_client(tmp_path)
    fake.status = "connected"

    with client:
        created = client.post("/api/sensors", json=slider(min=0.0, max=40.0)).json()
        with client.websocket_connect("/ws") as websocket:
            assert websocket.receive_json()["type"] == "snapshot"
            _set_value(websocket, created["id"], 999.0, "r-bad")  # outside [0, 40]
            _set_value(websocket, created["id"], 25.0, "r-good")
            received = _collect_until(websocket, lambda m: m.get("request_id") == "r-good")
            assert all(m.get("request_id") != "r-bad" for m in received)


# ---------------------------------------------------------------------------
# multi-client + abrupt disconnect
# ---------------------------------------------------------------------------


def test_broadcast_reaches_other_client_after_abrupt_disconnect(tmp_path: Path) -> None:
    client, _, _ = make_client(tmp_path)

    with client:
        with client.websocket_connect("/ws") as surviving:
            assert surviving.receive_json()["type"] == "snapshot"
            with client.websocket_connect("/ws") as departing:
                assert departing.receive_json()["type"] == "snapshot"
                created = client.post("/api/sensors", json=slider()).json()
                assert _wait_for(departing, "sensor_added")["sensor"] == created
                assert _wait_for(surviving, "sensor_added")["sensor"] == created
            # departing's session is gone; a later broadcast must not crash and
            # must still reach the surviving client.
            created2 = client.post("/api/sensors", json=slider(name="Extra")).json()
            assert _wait_for(surviving, "sensor_added")["sensor"] == created2


# ---------------------------------------------------------------------------
# heartbeat + close
# ---------------------------------------------------------------------------


def test_heartbeat_pings_reach_connected_client(tmp_path: Path) -> None:
    hub = Hub(heartbeat_interval=0.05)
    client, _, _ = make_client(tmp_path, hub)

    with client:
        with client.websocket_connect("/ws") as websocket:
            assert websocket.receive_json()["type"] == "snapshot"
            assert _wait_for(websocket, "ping", limit=50)["type"] == "ping"


async def test_hub_close_cancels_heartbeat_and_is_idempotent() -> None:
    hub = Hub(heartbeat_interval=0.005)
    hub.start()
    await asyncio.sleep(0.03)
    assert hub._heartbeat_task is not None and not hub._heartbeat_task.done()
    await hub.close()
    await hub.close()  # second close is a no-op
    assert hub._heartbeat_task is None


# ---------------------------------------------------------------------------
# mqtt status
# ---------------------------------------------------------------------------


def test_mqtt_status_delta_broadcast(tmp_path: Path) -> None:
    client, _, fake = make_client(tmp_path)

    with client:
        with client.websocket_connect("/ws") as websocket:
            assert websocket.receive_json()["type"] == "snapshot"
            fake.emit_status("connected")
            assert _wait_for(websocket, "mqtt_status")["status"] == "connected"
            fake.emit_status("reconnecting")
            assert _wait_for(websocket, "mqtt_status")["status"] == "reconnecting"
