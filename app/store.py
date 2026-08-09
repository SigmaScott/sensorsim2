"""In-memory config store with serialized mutations and change notifications.

``ConfigStore`` is the single owner of the app's runtime :class:`AppConfig` and
the only code path that writes ``config.yaml``. Every mutation applies to a
copy of the in-memory model, persists it atomically via
``app.config.save_config``, then swaps it in and notifies async subscribers, so
callers never observe a half-applied config. All mutations are serialized by one
:class:`asyncio.Lock` (plan: "concurrent config writes serialized by a single
asyncio lock; the file is only ever written by the store").

This module deliberately contains no business logic: the engine turns config
changes into MQTT publishes, and the API layer maps the :class:`KeyError` /
:class:`pydantic.ValidationError` raised here to HTTP errors.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from pydantic import TypeAdapter

from app.config import (
    AppConfig,
    BrokerConfig,
    SensorConfig,
    load_config,
    save_config,
)

logger = logging.getLogger(__name__)

#: An async callback invoked with each newly persisted config.
Subscriber = Callable[[AppConfig], Awaitable[None]]

#: Validates a raw sensor dict into the concrete type selected by its ``type``
#: discriminator (``SensorConfig`` is an ``Annotated`` union alias, so
#: ``model_validate`` is not callable on it directly).
_SENSOR_ADAPTER: TypeAdapter[SensorConfig] = TypeAdapter(SensorConfig)


class ConfigStore:
    """Holds the ``AppConfig`` in memory and persists every mutation to disk.

    Args:
        path: Config file to load on init and persist to. Defaults to the
            repo-root ``config.yaml`` (created with defaults when missing).
    """

    def __init__(self, path: str | Path = "config.yaml") -> None:
        self._path = Path(path)
        self._config: AppConfig = load_config(self._path)
        self._lock = asyncio.Lock()
        self._subscribers: list[Subscriber] = []

    @property
    def config(self) -> AppConfig:
        """The current in-memory config (replaced atomically per mutation)."""
        return self._config

    def subscribe(self, callback: Subscriber) -> None:
        """Register an async callback invoked with every newly persisted config.

        Callbacks are scheduled as tasks after the mutation is fully persisted
        and swapped in; a raising callback is logged and never breaks the store.
        """
        self._subscribers.append(callback)

    async def add_sensor(self, sensor: SensorConfig) -> AppConfig:
        """Append ``sensor``, persist, and return the new config."""
        async with self._lock:
            new = self._config.model_copy(
                update={"sensors": [*self._config.sensors, sensor]}
            )
            self._persist_and_swap(new)
        self._notify(new)
        return new

    async def update_sensor(self, sensor_id: uuid.UUID, patch: dict[str, Any]) -> AppConfig:
        """Apply ``patch`` to the sensor with ``sensor_id`` and persist.

        The patch is merged into the sensor's current fields and re-validated
        through pydantic, so invalid patches raise
        :class:`pydantic.ValidationError` (mapped to 422 by the API layer).
        Unknown ids raise :class:`KeyError` (mapped to 404).
        """
        async with self._lock:
            old = self._find_sensor(sensor_id)
            merged = {**old.model_dump(), **patch}
            merged["id"] = old.id  # ids are server-generated and immutable
            updated = _SENSOR_ADAPTER.validate_python(merged)
            new = self._config.model_copy(
                update={
                    "sensors": [
                        updated if s.id == sensor_id else s for s in self._config.sensors
                    ]
                }
            )
            self._persist_and_swap(new)
        self._notify(new)
        return new

    async def delete_sensor(self, sensor_id: uuid.UUID) -> AppConfig:
        """Remove the sensor with ``sensor_id`` and persist.

        Unknown ids raise :class:`KeyError` (mapped to 404 by the API layer).
        """
        async with self._lock:
            self._find_sensor(sensor_id)  # raises KeyError when unknown
            new = self._config.model_copy(
                update={
                    "sensors": [s for s in self._config.sensors if s.id != sensor_id]
                }
            )
            self._persist_and_swap(new)
        self._notify(new)
        return new

    async def reorder_sensors(self, ids: list[uuid.UUID]) -> AppConfig:
        """Reorder sensors to match ``ids`` (a permutation of all ids) and persist.

        ``ids`` must contain every current sensor id exactly once. Any other
        shape — missing, unknown, duplicated, or extra ids — raises
        :class:`ValueError` (mapped to 422 by the API layer) and changes
        nothing on disk or in memory.
        """
        async with self._lock:
            current_ids = [sensor.id for sensor in self._config.sensors]
            if len(ids) != len(current_ids) or set(ids) != set(current_ids):
                raise ValueError(
                    f"ids must contain every sensor id exactly once "
                    f"(expected {len(current_ids)} ids)"
                )
            by_id = {sensor.id: sensor for sensor in self._config.sensors}
            new = self._config.model_copy(
                update={"sensors": [by_id[sensor_id] for sensor_id in ids]}
            )
            self._persist_and_swap(new)
        self._notify(new)
        return new

    async def set_broker(self, patch: dict[str, Any]) -> AppConfig:
        """Apply ``patch`` to the broker config and persist."""
        async with self._lock:
            merged = {**self._config.broker.model_dump(), **patch}
            new_broker = BrokerConfig.model_validate(merged)
            new = self._config.model_copy(update={"broker": new_broker})
            self._persist_and_swap(new)
        self._notify(new)
        return new

    async def set_sensor_value(
        self, sensor_id: uuid.UUID, value: float | str | int
    ) -> AppConfig:
        """Update only the sensor's persisted ``value`` and persist.

        The new value is re-validated against the sensor's type, so out-of-range
        values raise :class:`pydantic.ValidationError` and change nothing.
        """
        async with self._lock:
            old = self._find_sensor(sensor_id)
            merged = {**old.model_dump(), "value": value}
            updated = _SENSOR_ADAPTER.validate_python(merged)
            new = self._config.model_copy(
                update={
                    "sensors": [
                        updated if s.id == sensor_id else s for s in self._config.sensors
                    ]
                }
            )
            self._persist_and_swap(new)
        self._notify(new)
        return new

    def _find_sensor(self, sensor_id: uuid.UUID) -> SensorConfig:
        for sensor in self._config.sensors:
            if sensor.id == sensor_id:
                return sensor
        raise KeyError(f"sensor {sensor_id} not found")

    def _persist_and_swap(self, new: AppConfig) -> None:
        save_config(self._path, new)
        self._config = new

    def _notify(self, new: AppConfig) -> None:
        for callback in self._subscribers:
            asyncio.create_task(self._notify_one(callback, new))

    async def _notify_one(self, callback: Subscriber, new: AppConfig) -> None:
        try:
            await callback(new)
        except Exception:
            # Subscriber boundary: a failing callback must never break the
            # mutation that just succeeded (plan-specified behavior).
            logger.exception("config subscriber callback failed")
