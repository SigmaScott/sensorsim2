"""WebSocket endpoint: snapshot-on-connect and the ``set_value`` command path.

One ``GET /ws`` websocket endpoint. On connect the client receives a full
``snapshot`` built from the store (never a REST fetch), then the endpoint loops
on ``receive_text`` handling ``set_value`` messages: the sensor and value are
validated against the sensor's concrete type model, the value is persisted and
published through the engine, and ``sensor_state`` plus ``publish_ack`` (or
``publish_failure`` when MQTT is not connected) are broadcast with the client's
``request_id``. All other events (sensor deltas, mqtt status, engine publish
failures) are pushed by the hub wiring in ``app.main`` — this module owns no
per-client state and does no polling.
"""

from __future__ import annotations

import json
import uuid
from typing import Any

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from pydantic import TypeAdapter, ValidationError

from app.config import SensorConfig
from app.engine import SimulationEngine
from app.hub import Hub
from app.mqtt import MQTTManager
from app.store import ConfigStore

#: Validates a raw sensor dict into the concrete type selected by its ``type``
#: discriminator — the same adapter the REST layer uses for sensor payloads.
_SENSOR_ADAPTER: TypeAdapter[SensorConfig] = TypeAdapter(SensorConfig)


def _snapshot(store: ConfigStore, mqtt: MQTTManager) -> dict[str, Any]:
    """Build the snapshot payload, mirroring ``GET /api/state`` + ``mqtt_status``."""
    return {
        "type": "snapshot",
        "broker": {
            **store.config.broker.model_dump(mode="json"),
            "status": mqtt.status,
        },
        "sensors": [sensor.model_dump(mode="json") for sensor in store.config.sensors],
        "mqtt_status": mqtt.status,
    }


def _find_sensor(store: ConfigStore, sensor_id: uuid.UUID) -> SensorConfig | None:
    for sensor in store.config.sensors:
        if sensor.id == sensor_id:
            return sensor
    return None


async def _handle_set_value(
    store: ConfigStore,
    engine: SimulationEngine,
    mqtt: MQTTManager,
    hub: Hub,
    message: dict[str, Any],
) -> None:
    """Validate and apply a ``set_value`` message, broadcasting the outcome.

    Unknown sensors and type-invalid values are ignored: nothing is persisted
    and no ack is sent (the REST layer maps the same failures to 404/422).
    """
    try:
        sensor_id = uuid.UUID(message["sensor_id"])
    except (KeyError, ValueError):
        return  # missing or malformed sensor id
    request_id = message.get("request_id")
    if request_id is None:
        return  # no correlation id: nothing to acknowledge
    sensor = _find_sensor(store, sensor_id)
    if sensor is None:
        return  # unknown sensor: ignore
    try:
        updated = _SENSOR_ADAPTER.validate_python(
            {**sensor.model_dump(), "value": message.get("value")}
        )
    except ValidationError:
        return  # type-invalid value: ignore
    await engine.set_value(sensor_id, updated.value)
    state = _find_sensor(store, sensor_id)
    if state is not None:
        await hub.broadcast(
            {
                "type": "sensor_state",
                "sensor": state.model_dump(mode="json"),
                "request_id": request_id,
            }
        )
    if mqtt.status == "connected":
        await hub.broadcast({"type": "publish_ack", "request_id": request_id})
    else:
        await hub.broadcast({"type": "publish_failure", "request_id": request_id})


def create_ws_router(
    store: ConfigStore,
    engine: SimulationEngine,
    mqtt: MQTTManager,
    hub: Hub,
) -> APIRouter:
    """Build the websocket router bound to the injected store/engine/mqtt/hub."""
    router = APIRouter()

    @router.websocket("/ws")
    async def websocket_endpoint(websocket: WebSocket) -> None:
        await hub.connect(websocket)
        try:
            await websocket.send_text(json.dumps(_snapshot(store, mqtt)))
            while True:
                text = await websocket.receive_text()
                try:
                    message = json.loads(text)
                except json.JSONDecodeError:
                    continue  # malformed client frame: ignore, keep the socket
                if isinstance(message, dict) and message.get("type") == "set_value":
                    await _handle_set_value(store, engine, mqtt, hub, message)
        except WebSocketDisconnect:
            pass
        finally:
            hub.disconnect(websocket)

    return router
