"""REST API for the sensor-simulator: sensor CRUD, broker config, state snapshot, manual publish.

The API is a thin facade over the :class:`ConfigStore` (all persistence) and the
:class:`MQTTManager` (all publishing) — it contains no business logic of its own.
Store errors are mapped to HTTP here: unknown sensor ids raise ``KeyError`` and
become 404, invalid data raises ``pydantic.ValidationError`` and becomes 422.
``create_router`` binds the router to concrete store/MQTT instances so tests can
inject a tmp-path store and a fake MQTT manager; ``app.main.create_app`` builds
the real wiring.
"""

from __future__ import annotations

import uuid
from typing import Any

import aiomqtt
from fastapi import APIRouter, HTTPException, status
from pydantic import TypeAdapter, ValidationError

from app.config import SensorConfig
from app.engine import build_payload
from app.mqtt import MQTTManager
from app.store import ConfigStore

#: Validates a raw sensor dict into the concrete type selected by its ``type``
#: discriminator (``SensorConfig`` is an ``Annotated`` union alias, so
#: ``model_validate`` is not callable on it directly — ``TypeAdapter`` is the
#: canonical equivalent).
_SENSOR_ADAPTER: TypeAdapter[SensorConfig] = TypeAdapter(SensorConfig)


def _find_sensor(store: ConfigStore, sensor_id: uuid.UUID) -> SensorConfig:
    """Return the sensor with ``sensor_id``, raising ``KeyError`` when unknown."""
    for sensor in store.config.sensors:
        if sensor.id == sensor_id:
            return sensor
    raise KeyError(f"sensor {sensor_id} not found")


def _require_uuid4(sensor_id: uuid.UUID) -> uuid.UUID:
    """Reject non-uuid4 ids with a 422 (plan: "uuid4 path param validation")."""
    if sensor_id.version != 4:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"sensor id must be a UUIDv4, got {sensor_id}",
        )
    return sensor_id


def _not_found(exc: KeyError) -> HTTPException:
    """Map a store ``KeyError`` (unknown sensor id) to an HTTP 404."""
    return HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))


def _invalid(exc: ValidationError) -> HTTPException:
    """Map a pydantic ``ValidationError`` to an HTTP 422 with the pydantic message."""
    return HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc))


def create_router(store: ConfigStore, mqtt: MQTTManager) -> APIRouter:
    """Build the API router bound to ``store`` and ``mqtt``."""
    router = APIRouter(prefix="/api")

    @router.get("/sensors")
    async def list_sensors() -> list[dict[str, Any]]:
        return [sensor.model_dump(mode="json") for sensor in store.config.sensors]

    @router.post("/sensors", status_code=status.HTTP_201_CREATED)
    async def create_sensor(body: dict[str, Any]) -> dict[str, Any]:
        try:
            sensor = _SENSOR_ADAPTER.validate_python(body)
        except ValidationError as exc:
            raise _invalid(exc) from exc
        await store.add_sensor(sensor)
        return sensor.model_dump(mode="json")

    #: Registered before /sensors/{sensor_id} so "order" is never parsed as an
    #: id path param (Starlette matches routes in registration order).
    @router.put("/sensors/order")
    async def reorder_sensors(body: dict[str, Any]) -> list[dict[str, Any]]:
        raw_ids = body.get("ids")
        if not isinstance(raw_ids, list):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail='body must include "ids": a list of sensor UUIDv4s',
            )
        try:
            ids = [uuid.UUID(str(sensor_id)) for sensor_id in raw_ids]
        except (ValueError, TypeError) as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"invalid sensor id: {exc}",
            ) from exc
        for sensor_id in ids:
            _require_uuid4(sensor_id)
        try:
            await store.reorder_sensors(ids)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=str(exc),
            ) from exc
        return [sensor.model_dump(mode="json") for sensor in store.config.sensors]

    @router.get("/sensors/{sensor_id}")
    async def get_sensor(sensor_id: uuid.UUID) -> dict[str, Any]:
        _require_uuid4(sensor_id)
        try:
            sensor = _find_sensor(store, sensor_id)
        except KeyError as exc:
            raise _not_found(exc) from exc
        return sensor.model_dump(mode="json")

    @router.put("/sensors/{sensor_id}")
    async def update_sensor(sensor_id: uuid.UUID, body: dict[str, Any]) -> dict[str, Any]:
        _require_uuid4(sensor_id)
        try:
            await store.update_sensor(sensor_id, body)
        except KeyError as exc:
            raise _not_found(exc) from exc
        except ValidationError as exc:
            raise _invalid(exc) from exc
        return _find_sensor(store, sensor_id).model_dump(mode="json")

    @router.delete("/sensors/{sensor_id}", status_code=status.HTTP_204_NO_CONTENT)
    async def delete_sensor(sensor_id: uuid.UUID) -> None:
        _require_uuid4(sensor_id)
        try:
            await store.delete_sensor(sensor_id)
        except KeyError as exc:
            raise _not_found(exc) from exc

    @router.post("/sensors/{sensor_id}/publish")
    async def publish_sensor(sensor_id: uuid.UUID) -> dict[str, Any]:
        _require_uuid4(sensor_id)
        try:
            sensor = _find_sensor(store, sensor_id)
        except KeyError as exc:
            raise _not_found(exc) from exc
        if not sensor.enabled:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"sensor {sensor_id} is disabled and cannot publish",
            )
        payload = build_payload(sensor)
        try:
            await mqtt.publish(sensor.topic, payload)
        except aiomqtt.MqttError as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="MQTT broker is not connected",
            ) from exc
        return {
            "sensor_id": str(sensor.id),
            "topic": sensor.topic,
            "payload": payload,
        }

    @router.get("/broker")
    async def get_broker() -> dict[str, Any]:
        return store.config.broker.model_dump(mode="json")

    @router.put("/broker")
    async def update_broker(body: dict[str, Any]) -> dict[str, Any]:
        try:
            new = await store.set_broker(body)
        except ValidationError as exc:
            raise _invalid(exc) from exc
        return new.broker.model_dump(mode="json")

    @router.get("/state")
    async def get_state() -> dict[str, Any]:
        return {
            "broker": {
                **store.config.broker.model_dump(mode="json"),
                "status": mqtt.status,
            },
            "sensors": [sensor.model_dump(mode="json") for sensor in store.config.sensors],
        }

    return router
