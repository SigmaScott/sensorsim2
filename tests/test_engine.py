"""Tests for app/engine.py: per-sensor publish tasks, on-change, diff reconcile.

Uses a ``FakePublisher`` (records (topic, payload) tuples; toggles a simulated
broker-down via ``raise_on_publish``) — no real MQTT broker is involved.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import aiomqtt
import pytest

from app.config import ByteConfig, SensorConfig, SliderConfig, SwitchConfig
from app.engine import SimulationEngine, build_payload
from app.store import ConfigStore

# ---------------------------------------------------------------------------
# fakes and helpers
# ---------------------------------------------------------------------------


class FakePublisher:
    """In-memory MQTT stand-in: records (topic, payload) tuples, can simulate a broker down."""

    def __init__(self) -> None:
        self.publishes: list[tuple[str, str]] = []
        self.raise_on_publish = False

    async def publish(
        self, topic: str, payload_str: str, qos: int = 0, retain: bool = False
    ) -> None:
        if self.raise_on_publish:
            raise aiomqtt.MqttError("simulated broker down")
        self.publishes.append((topic, payload_str))


def slider(**overrides: object) -> SliderConfig:
    data: dict[str, object] = {
        "name": "Temperature",
        "topic": "room/temp",
        "min": 0.0,
        "max": 40.0,
        "step": 0.1,
        "value": 22.4,
    }
    data.update(overrides)
    return SliderConfig.model_validate(data)


def switch(**overrides: object) -> SwitchConfig:
    data: dict[str, object] = {
        "name": "Pump",
        "topic": "pump/switch",
        "on_payload": "ON",
        "off_payload": "OFF",
        "value": "ON",
    }
    data.update(overrides)
    return SwitchConfig.model_validate(data)


def byte(**overrides: object) -> ByteConfig:
    data: dict[str, object] = {
        "name": "Register",
        "topic": "reg/byte",
        "value": 204,
    }
    data.update(overrides)
    return ByteConfig.model_validate(data)


def event_collector() -> tuple[
    list[tuple[str, dict[str, Any]]], Callable[[str, dict[str, Any]], None]
]:
    events: list[tuple[str, dict[str, Any]]] = []

    def collect(event_type: str, payload: dict[str, Any]) -> None:
        events.append((event_type, payload))

    return events, collect


@dataclass(frozen=True, slots=True)
class Harness:
    store: ConfigStore
    engine: SimulationEngine
    publisher: FakePublisher
    events: list[tuple[str, dict[str, Any]]]


@pytest.fixture
async def harness(tmp_path: Path) -> AsyncIterator[Harness]:
    publisher = FakePublisher()
    events, on_event = event_collector()
    store = ConfigStore(tmp_path / "config.yaml")
    engine = SimulationEngine(store, publisher, on_event)
    yield Harness(store, engine, publisher, events)
    await engine.shutdown()


async def wait_for_condition(condition: Callable[[], bool], timeout: float = 2.0) -> None:
    """Await until ``condition`` holds; bounded by ``asyncio.wait_for``, never a bare sleep."""

    async def poll() -> None:
        while not condition():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(poll(), timeout)


async def wait_for_publishes(
    publisher: FakePublisher, count: int, timeout: float = 2.0
) -> None:
    await wait_for_condition(lambda: len(publisher.publishes) >= count, timeout)


# ---------------------------------------------------------------------------
# build_payload — locked payload rules
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sensor", "expected"),
    [
        (slider(), "22.4"),
        (slider(payload_mode="template", template='{"v":{{value}}}'), '{"v":22.4}'),
        (switch(), "ON"),
        (switch(payload_mode="template", template="state={{value}}"), "state=ON"),
        (byte(), "11001100"),
        (byte(payload_mode="template", template="0b{{value}}"), "0b11001100"),
    ],
)
def test_build_payload(sensor: SensorConfig, expected: str) -> None:
    assert build_payload(sensor) == expected


# ---------------------------------------------------------------------------
# engine lifecycle
# ---------------------------------------------------------------------------


async def test_publish_on_start_publishes_persisted_value(harness: Harness) -> None:
    sensor = slider()
    await harness.store.add_sensor(sensor)
    await harness.engine.start()

    await wait_for_publishes(harness.publisher, 1, timeout=1.0)

    assert harness.publisher.publishes == [("room/temp", "22.4")]


async def test_interval_cadence_publishes_about_ten_per_second(harness: Harness) -> None:
    sensor = slider(interval=0.1)
    await harness.store.add_sensor(sensor)
    await harness.engine.start()

    await wait_for_publishes(harness.publisher, 8, timeout=1.5)

    assert len(harness.publisher.publishes) >= 8
    assert all(payload == "22.4" for _topic, payload in harness.publisher.publishes)


async def test_set_value_publishes_immediately_before_next_interval(harness: Harness) -> None:
    sensor = slider(interval=10.0)
    await harness.store.add_sensor(sensor)
    await harness.engine.start()
    await wait_for_publishes(harness.publisher, 1, timeout=1.0)

    await harness.engine.set_value(sensor.id, 30.5)

    await wait_for_publishes(harness.publisher, 2, timeout=1.0)
    assert harness.publisher.publishes[-1] == ("room/temp", "30.5")


async def test_added_sensor_starts_publishing(harness: Harness) -> None:
    await harness.engine.start()  # empty store: no tasks yet

    sensor = slider(topic="kitchen/temp", value=18.5)
    await harness.store.add_sensor(sensor)

    await wait_for_publishes(harness.publisher, 1, timeout=1.0)
    assert harness.publisher.publishes[0] == ("kitchen/temp", "18.5")


async def test_update_interval_changes_cadence_without_engine_restart(
    harness: Harness,
) -> None:
    sensor = slider(interval=5.0)
    await harness.store.add_sensor(sensor)
    await harness.engine.start()
    await wait_for_publishes(harness.publisher, 1, timeout=1.0)

    await harness.store.update_sensor(sensor.id, {"interval": 0.1})

    # At the old 5s cadence this would need ~25s; hot-reload must deliver the
    # additional publishes inside a second.
    await wait_for_publishes(harness.publisher, 6, timeout=1.5)
    assert len(harness.publisher.publishes) >= 6


async def test_deleted_sensor_stops_publishing(harness: Harness) -> None:
    sensor = slider(interval=0.1)
    await harness.store.add_sensor(sensor)
    await harness.engine.start()
    await wait_for_publishes(harness.publisher, 3, timeout=1.0)
    count_before = len(harness.publisher.publishes)

    await harness.store.delete_sensor(sensor.id)
    await wait_for_condition(lambda: sensor.id not in harness.engine._tasks, timeout=1.0)

    await asyncio.sleep(0.3)
    assert len(harness.publisher.publishes) == count_before


async def test_disabled_sensor_publishes_nothing(harness: Harness) -> None:
    sensor = slider(enabled=False, interval=0.1)
    await harness.store.add_sensor(sensor)
    await harness.engine.start()

    await asyncio.sleep(0.3)
    assert harness.publisher.publishes == []

    await harness.engine.set_value(sensor.id, 10.0)
    assert harness.publisher.publishes == []
    assert harness.store.config.sensors[0].value == 10.0  # value still persisted


async def test_publish_failure_emits_event_and_task_recovers(harness: Harness) -> None:
    sensor = slider(interval=0.1)
    await harness.store.add_sensor(sensor)
    await harness.engine.start()
    await wait_for_publishes(harness.publisher, 1, timeout=1.0)

    harness.publisher.raise_on_publish = True
    await wait_for_condition(
        lambda: any(t == "publish_failure" for t, _p in harness.events), timeout=1.0
    )
    assert ("publish_failure", {"sensor_id": str(sensor.id), "topic": "room/temp"}) in (
        harness.events
    )
    assert sensor.id in harness.engine._tasks  # task survives the failure

    failed_count = len(harness.publisher.publishes)
    harness.publisher.raise_on_publish = False
    await wait_for_condition(
        lambda: len(harness.publisher.publishes) > failed_count, timeout=1.0
    )
    assert sensor.id in harness.engine._tasks


async def test_shutdown_cancels_all_tasks_and_is_idempotent(harness: Harness) -> None:
    sensors = [
        slider(interval=0.1, topic=f"room/{i}", value=float(i)) for i in range(3)
    ]
    for sensor in sensors:
        await harness.store.add_sensor(sensor)
    await harness.engine.start()
    await wait_for_publishes(harness.publisher, 3, timeout=1.0)

    await harness.engine.shutdown()
    assert harness.engine._tasks == {}

    await harness.engine.shutdown()  # second call is a no-op
    assert harness.engine._tasks == {}
