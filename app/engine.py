"""Simulation engine: one publish task per enabled sensor, reconciled on config change.

The engine turns the persisted config into live MQTT traffic. Each enabled
sensor gets a background task that publishes the persisted value once on
start and then re-publishes the sensor's current state every ``interval``
seconds. A task never dies on broker errors: a failed publish emits a
``"publish_failure"`` event through the constructor-injected sink and the
loop simply retries on the next tick — there is no queuing while
disconnected and no persistence beyond the store.

Config changes arrive through the ``ConfigStore`` change notifications and
are reconciled by diffing the previous snapshot: added sensors start tasks,
removed sensors cancel theirs (guarded ``CancelledError``), and sensors whose
runtime-relevant fields changed (topic / interval / enabled / payload-mode /
per-type payload fields) are cancelled and recreated. Broker changes are
deliberately ignored here — the MQTT manager reconnects on its own.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal, Protocol, assert_never

import aiomqtt

from app.config import (
    AppConfig,
    ByteConfig,
    SensorConfig,
    SliderConfig,
    SwitchConfig,
    format_value,
)
from app.store import ConfigStore

logger = logging.getLogger(__name__)


class Publisher(Protocol):
    """Minimal publish surface the engine needs.

    Satisfied by :class:`app.mqtt.MQTTManager` in production and by the
    ``FakePublisher`` in tests; raises :class:`aiomqtt.MqttError` when the
    broker is unreachable.
    """

    async def publish(
        self, topic: str, payload_str: str, qos: int = 0, retain: bool = False
    ) -> None: ...


def build_payload(sensor: SensorConfig) -> str:
    """Render the wire payload for a sensor per the locked payload rules.

    slider -> ``format_value(value, step)``; switch -> the raw value string;
    byte -> an 8-char MSB-first binary string of ``int(value)``. In template
    mode the plain payload is substituted into ``template``'s ``{{value}}``
    placeholder.
    """
    match sensor:
        case SliderConfig() as s:
            value = s.value if s.value is not None else s.min
            rendered = format_value(value, s.step)
        case SwitchConfig() as s:
            rendered = s.value if s.value is not None else s.on_payload
        case ByteConfig() as s:
            rendered = f"{s.value:08b}"
        case unreachable:
            assert_never(unreachable)
    if sensor.payload_mode == "template":
        template = sensor.template
        assert template is not None  # guaranteed by the config model validator
        return template.replace("{{value}}", rendered)
    return rendered


@dataclass(frozen=True, slots=True)
class _RuntimeSpec:
    """Fields whose change requires recreating a sensor's publish task.

    ``value`` is deliberately excluded: tasks re-read the live value from the
    store on every tick and ``set_value`` publishes immediately, so a value
    change must not churn (cancel + recreate) the task.
    """

    topic: str
    interval: float
    enabled: bool
    payload_mode: Literal["number", "template"]
    template: str | None
    step: float | None = None
    on_payload: str | None = None
    off_payload: str | None = None

    @classmethod
    def from_sensor(cls, sensor: SensorConfig) -> _RuntimeSpec:
        match sensor:
            case SliderConfig() as s:
                return cls(
                    s.topic, s.interval, s.enabled, s.payload_mode, s.template, step=s.step
                )
            case SwitchConfig() as s:
                return cls(
                    s.topic,
                    s.interval,
                    s.enabled,
                    s.payload_mode,
                    s.template,
                    on_payload=s.on_payload,
                    off_payload=s.off_payload,
                )
            case ByteConfig() as s:
                return cls(s.topic, s.interval, s.enabled, s.payload_mode, s.template)
            case unreachable:
                assert_never(unreachable)


class SimulationEngine:
    """Starts a publish task per enabled sensor and reconciles on config change.

    Args:
        store: The config store; the engine subscribes to its change
            notifications and reads the sensors' current state from it.
        publisher: The MQTT publish surface (``MQTTManager`` in production).
        on_event: Optional sink receiving ``(type, payload)`` events — e.g.
            ``("publish_failure", {...})`` — to feed the WebSocket hub later.
    """

    def __init__(
        self,
        store: ConfigStore,
        publisher: Publisher,
        on_event: Callable[[str, dict[str, Any]], None] | None = None,
    ) -> None:
        self._store = store
        self._publisher = publisher
        self._on_event: Callable[[str, dict[str, Any]], None] = (
            on_event if on_event is not None else lambda _type, _payload: None
        )
        self._tasks: dict[uuid.UUID, asyncio.Task[None]] = {}
        self._specs: dict[uuid.UUID, _RuntimeSpec] = {}
        self._reconcile_lock = asyncio.Lock()
        self._closed = False
        store.subscribe(self._on_config_changed)

    async def start(self) -> None:
        """Reconcile the engine with the store's current config (idempotent)."""
        async with self._reconcile_lock:
            await self._reconcile(self._store.config)

    async def _on_config_changed(self, config: AppConfig) -> None:
        if self._closed:
            return
        async with self._reconcile_lock:
            if self._closed:
                return
            await self._reconcile(config)

    async def _reconcile(self, config: AppConfig) -> None:
        by_id = {s.id: s for s in config.sensors}
        for sensor_id, task in list(self._tasks.items()):
            sensor = by_id.get(sensor_id)
            if sensor is None:
                await self._stop_task(sensor_id, task)
            elif not sensor.enabled:
                await self._stop_task(sensor_id, task)
            elif self._specs.get(sensor_id) != _RuntimeSpec.from_sensor(sensor):
                await self._stop_task(sensor_id, task)
        for sensor in config.sensors:
            if sensor.enabled and sensor.id not in self._tasks:
                self._start_task(sensor)

    async def _stop_task(self, sensor_id: uuid.UUID, task: asyncio.Task[None]) -> None:
        """Cancel a task and await its end; guarded so it never raises."""
        self._tasks.pop(sensor_id, None)
        self._specs.pop(sensor_id, None)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    def _start_task(self, sensor: SensorConfig) -> None:
        self._specs[sensor.id] = _RuntimeSpec.from_sensor(sensor)
        self._tasks[sensor.id] = asyncio.create_task(self._sensor_task(sensor.id))

    async def _sensor_task(self, sensor_id: uuid.UUID) -> None:
        """Publish-on-start, then the sensor's current state every ``interval``."""
        sensor = self._current_sensor(sensor_id)
        if sensor is None:
            return
        await self._publish(sensor)
        while True:
            await asyncio.sleep(sensor.interval)
            sensor = self._current_sensor(sensor_id)
            if sensor is None:
                return
            await self._publish(sensor)

    def _current_sensor(self, sensor_id: uuid.UUID) -> SensorConfig | None:
        for sensor in self._store.config.sensors:
            if sensor.id == sensor_id:
                return sensor
        return None

    async def _publish(self, sensor: SensorConfig) -> None:
        """Publish the sensor's current payload; a broker failure drops the attempt."""
        if not sensor.enabled:
            return
        try:
            await self._publisher.publish(sensor.topic, build_payload(sensor))
        except aiomqtt.MqttError:
            # Broker down: no queue, just report it and retry on the next tick.
            logger.debug("publish failed for %s (%s)", sensor.id, sensor.topic)
            self._emit("publish_failure", {"sensor_id": str(sensor.id), "topic": sensor.topic})

    def _emit(self, event_type: str, payload: dict[str, Any]) -> None:
        try:
            self._on_event(event_type, payload)
        except Exception:
            # Subscriber boundary (same pattern as the store): a raising sink
            # must never kill the publishing task.
            logger.exception("event sink callback failed for %s", event_type)

    async def set_value(self, sensor_id: uuid.UUID, value: float | str | int) -> None:
        """Persist ``value`` through the store and publish it immediately."""
        await self._store.set_sensor_value(sensor_id, value)
        sensor = self._current_sensor(sensor_id)
        if sensor is not None and sensor.enabled:
            await self._publish(sensor)

    async def shutdown(self) -> None:
        """Cancel and await every sensor task; idempotent, safe from the lifespan."""
        self._closed = True
        async with self._reconcile_lock:
            tasks = list(self._tasks.values())
            self._tasks.clear()
            self._specs.clear()
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
