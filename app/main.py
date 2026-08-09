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
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.api import create_router
from app.config import AppConfig, SensorConfig
from app.engine import SimulationEngine
from app.hub import Hub
from app.mqtt import MQTTManager, StatusCallback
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
        order_changed = list(previous) != list(current)
        if order_changed:
            await hub.broadcast(
                {
                    "type": "sensors_reordered",
                    "ids": [str(sensor_id) for sensor_id in current],
                }
            )
        previous = current

    return watcher


def _broker_delta_watcher(
    mqtt: _DeferredMQTT, initial: AppConfig
) -> Callable[[AppConfig], Awaitable[None]]:
    """Return an async store watcher that reconfigures MQTT on broker change.

    The engine deliberately ignores broker changes, so this is the only place
    a ``config.yaml`` / UI broker edit reaches the live client: when the new
    broker differs from the previously seen one, the running MQTT manager is
    stopped and rebuilt against the new host/port/credentials.
    """

    previous = initial.broker.model_dump()

    async def watcher(config: AppConfig) -> None:
        nonlocal previous
        current = config.broker.model_dump()
        if current == previous:
            return
        previous = current
        await mqtt.reconfigure(
            config.broker.host,
            config.broker.port,
            username=config.broker.username,
            password=config.broker.password,
            tls=config.broker.tls,
            ca_cert=config.broker.ca_cert,
        )

    return watcher


class _DeferredMQTT:
    """Loop-safe stand-in for :class:`MQTTManager` built before the loop runs.

    aiomqtt's ``Client`` binds asyncio primitives to the loop running at
    construction time, so the real manager cannot be built while uvicorn
    imports the app (no loop exists yet). This proxy builds the real manager
    on first use — inside the lifespan, where the loop is running — and
    forwards every call. Only the default (no-injection) path uses it; tests
    keep injecting their fake MQTT manager unchanged.
    """

    def __init__(
        self,
        hostname: str,
        port: int,
        *,
        username: str | None = None,
        password: str | None = None,
        tls: bool = False,
        ca_cert: str | None = None,
    ) -> None:
        self._args = (hostname, port)
        self._kwargs = {
            "username": username,
            "password": password,
            "tls": tls,
            "ca_cert": ca_cert,
        }
        self._mqtt: MQTTManager | None = None
        self._subscribers: list[StatusCallback] = []

    def _ensure(self) -> MQTTManager:
        if self._mqtt is None:
            self._mqtt = MQTTManager(*self._args, **self._kwargs)
            for callback in self._subscribers:
                self._mqtt.subscribe(callback)
            self._subscribers = []
        return self._mqtt

    async def reconfigure(
        self,
        hostname: str,
        port: int,
        *,
        username: str | None = None,
        password: str | None = None,
        tls: bool = False,
        ca_cert: str | None = None,
    ) -> None:
        """Point the live client at a new broker; effective immediately.

        When the real manager has not been built yet (broker saved before the
        loop started), just update the stored args so ``_ensure`` builds the
        client with the new broker on first use.
        """
        self._args = (hostname, port)
        self._kwargs = {
            "username": username,
            "password": password,
            "tls": tls,
            "ca_cert": ca_cert,
        }
        if self._mqtt is not None:
            await self._mqtt.reconfigure(*self._args, **self._kwargs)

    @property
    def status(self) -> str:
        return self._mqtt.status if self._mqtt is not None else "disconnected"

    def subscribe(self, callback: StatusCallback) -> None:
        if self._mqtt is None:
            self._subscribers.append(callback)
        else:
            self._mqtt.subscribe(callback)

    def start(self) -> asyncio.Task[None]:
        return self._ensure().start()

    async def stop(self) -> None:
        if self._mqtt is not None:
            await self._mqtt.stop()

    async def publish(
        self, topic: str, payload_str: str, qos: int = 0, retain: bool = False
    ) -> None:
        await self._ensure().publish(topic, payload_str, qos=qos, retain=retain)


def create_app(
    store: ConfigStore | None = None,
    mqtt: MQTTManager | None = None,
    hub: Hub | None = None,
) -> FastAPI:
    """Build the app; the default store loads the repo-root ``config.yaml``."""
    if store is None:
        store = ConfigStore()
    if mqtt is None:
        broker = store.config.broker
        mqtt = _DeferredMQTT(
            broker.host,
            broker.port,
            username=broker.username,
            password=broker.password,
            tls=broker.tls,
            ca_cert=broker.ca_cert,
        )
    if hub is None:
        hub = Hub()
    engine = SimulationEngine(store, mqtt, on_event=_engine_event_sink(hub))
    store.subscribe(_store_delta_watcher(hub, store.config))
    store.subscribe(_broker_delta_watcher(mqtt, store.config))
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

    # Static frontend. Paths resolve from the repo root so uvicorn works from
    # any CWD; the directories are created (not merely required to exist) so
    # tests that mount the app before scripts/build_css.sh has run keep
    # working on a fresh clone where web/static is gitignored.
    web_root = Path(__file__).resolve().parent.parent / "web"
    web_static = web_root / "static"
    web_js = web_root / "js"
    web_static.mkdir(parents=True, exist_ok=True)
    web_js.mkdir(parents=True, exist_ok=True)
    app.mount("/static", StaticFiles(directory=web_static), name="static")
    app.mount("/js", StaticFiles(directory=web_js), name="js")

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        """Serve the dashboard shell."""
        return FileResponse(web_root / "index.html")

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
