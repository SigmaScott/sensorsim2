"""FastAPI application wiring for the sensor-simulator.

Owns the process lifecycle (plan "Engine lifecycle"): one :class:`ConfigStore`
(loads the YAML in its constructor), one :class:`MQTTManager` and one
:class:`SimulationEngine`. Startup order is store.load (constructor) →
engine.start → manager start; shutdown is the reverse: engine.shutdown →
mqtt.stop.

``create_app`` accepts an injected store and MQTT manager so tests can run
against a tmp-path config file and a fake MQTT manager without touching the
repo ``config.yaml``. The module-level ``app`` (the uvicorn target
``app.main:app``) is built lazily on first attribute access so that importing
this module never writes the repo config file.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI

from app.api import create_router
from app.engine import SimulationEngine
from app.mqtt import MQTTManager
from app.store import ConfigStore


def _noop_event(event_type: str, payload: dict[str, Any]) -> None:
    """Placeholder engine event sink - the WebSocket Hub wires real events in Todo 7.

    The engine invokes the sink synchronously (``on_event(type, payload)``).
    """


def create_app(store: ConfigStore | None = None, mqtt: MQTTManager | None = None) -> FastAPI:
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
    engine = SimulationEngine(store, mqtt, on_event=_noop_event)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await engine.start()
        mqtt.start()
        yield
        await engine.shutdown()
        await mqtt.stop()

    app = FastAPI(title="Sensor Simulator", lifespan=lifespan)
    app.include_router(create_router(store, mqtt))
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
