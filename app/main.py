"""FastAPI application wiring for the sensor-simulator.

Owns the process lifecycle (plan "Engine lifecycle"): one :class:`ConfigStore`
(loads the YAML in its constructor), one :class:`MQTTManager`, one
:class:`SimulationEngine` and one :class:`Hub`. Startup order is store.load
(constructor) → engine.start → mqtt.start → hub.start; shutdown is the
reverse: engine.shutdown → mqtt.stop → hub.close.

Event wiring: the engine's ``on_event`` sink, the MQTT status callback and the
store's config-change notifications are all funneled into ``hub.broadcast`` so
every websocket client sees the same event stream (snapshot on connect, then
deltas). The store callback carries the full new :class:`AppConfig`, so this
module diffs consecutive configs to synthesize ``sensor_added`` /
``sensor_updated`` / ``sensor_deleted`` deltas.

``create_app`` accepts an injected store, MQTT manager and hub so tests can run
against a tmp-path config file, a fake MQTT manager and a tiny-heartbeat hub
without touching the repo ``config.yaml``. The module-level ``app`` (the uvicorn
target ``app.main:app``) is built lazily on first attribute access so that
importing this module never writes the repo config file.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI

from app.api import create_router
from app.config import AppConfig, SensorConfig
from app.engine import SimulationEngine
from app.hub import Hub
from app.mqtt import MQTTManager
from app.store import ConfigStore
from app.ws import create_ws_router


def _fire(hub: Hub, message: dict[str, Any]) -> None:
    """Schedule ``hub.broadcast`` from a sync callback (engine sink, mqtt cb).

    In production the callbacks run inside the app's event loop, so the
    broadcast is scheduled as a task. When a callback arrives from a thread
    without a running loop — only possible when a test drives a fake manager —
    hand the coroutine to the app loop via ``run_coroutine_threadsafe``.
    """
    loop = hub.loop
    if loop is None or loop.is_closed():
        return  # hub not started or already shut down: nothing can receive
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        asyncio.run_coroutine_threadsafe(hub.broadcast(message), loop)
    else:
        asyncio.create_task(hub.broadcast(message))


def _engine_event_sink(hub: Hub) -> Callable[[str, dict[str, Any]], None]:
    """Return the engine's sync event sink, fanning events out over the hub."""

    def sink(event_type: str, payload: dict[str, Any]) -> None:
        _fire(hub, {"type": event_type, **payload})

    return sink


def _mqtt_status_callback(hub: Hub) -> Callable[[str], None]:
    """Return the (sync) MQTT status callback, broadcasting status deltas."""

    def callback(status: str) -> None:
        _fire(hub, {"type": "mqtt_status", "status": status})

    return callback


def _store_delta_watcher(
    hub: Hub, initial: AppConfig
) -> Callable[[AppConfig], Awaitable[None]]:
    """Return an async store watcher that broadcasts sensor deltas.

    The store notifies subscribers with the full new config, so consecutive
    configs are diffed by sensor id: a new id is ``sensor_added``, a missing id
    is ``sensor_deleted``, and changed fields are ``sensor_updated``.
    """

    previous: dict[uuid.UUID, SensorConfig] = {
        sensor.id: sensor for sensor in initial.sensors
    }

    async def watcher(config: AppConfig) -> None:
        nonlocal previous
        current = {sensor.id: sensor for sensor in config.sensors}
        for sensor_id, sensor in current.items():
            if sensor_id not in previous:
                await hub.broadcast(
                    {"type": "sensor_added", "sensor": sensor.model_dump(mode="json")}
                )
            elif sensor.model_dump() != previous[sensor_id].model_dump():
                await hub.broadcast(
                    {"type": "sensor_updated", "sensor": sensor.model_dump(mode="json")}
                )
        for sensor_id in previous.keys() - current.keys():
            await hub.broadcast({"type": "sensor_deleted", "sensor_id": str(sensor_id)})
        previous = current

    return watcher


def create_app(
    store: ConfigStore | None = None,
    mqtt: MQTTManager | None = None,
    hub: Hub | None = None,
) -> FastAPI:
    """Build the app; the default store loads the repo-root ``config.yaml``."""
    if store is None:
        store = ConfigStore()
    if mqtt is None:
        mqtt = MQTTManager(
            store.config.broker.host,
            store.config.broker.port,
            username=store.config.broker.username,
            password=store.config.broker.password,
        )
    if hub is None:
        hub = Hub()
    engine = SimulationEngine(store, mqtt, on_event=_engine_event_sink(hub))
    store.subscribe(_store_delta_watcher(hub, store.config))
    mqtt.subscribe(_mqtt_status_callback(hub))

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await engine.start()
        mqtt.start()
        hub.start()
        yield
        await engine.shutdown()
        await mqtt.stop()
        await hub.close()

    app = FastAPI(title="Sensor Simulator", lifespan=lifespan)
    app.include_router(create_router(store, mqtt))
    app.include_router(create_ws_router(store, engine, mqtt, hub))
    return app


_APP: FastAPI | None = None


def __getattr__(name: str) -> FastAPI:
    """Build the uvicorn target ``app.main:app`` lazily on first access.

    Importing this module must not construct the default store (which would
    create the repo ``config.yaml``); only ``uvicorn app.main:app`` triggers
    the attribute access that does.
    """
    global _APP
    if name == "app":
        if _APP is None:
            _APP = create_app()
        return _APP
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
