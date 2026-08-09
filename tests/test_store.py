"""Tests for app/store.py: serialized mutations, atomic persist, change notifications."""

from __future__ import annotations

import asyncio
import uuid
from pathlib import Path

import pytest
from pydantic import ValidationError

from app.config import AppConfig, SliderConfig, load_config
from app.store import ConfigStore


def slider(**overrides: object) -> SliderConfig:
    """A valid slider sensor; override fields via keyword args."""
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


def subscribe_queue(store: ConfigStore) -> asyncio.Queue[AppConfig]:
    """Register an async subscriber that enqueues every notified config."""
    queue: asyncio.Queue[AppConfig] = asyncio.Queue()

    async def collect(config: AppConfig) -> None:
        await queue.put(config)

    store.subscribe(collect)
    return queue


async def next_config(queue: asyncio.Queue[AppConfig], timeout: float = 1.0) -> AppConfig:
    """Await the next notified config, failing on timeout."""
    return await asyncio.wait_for(queue.get(), timeout)


# ---------------------------------------------------------------------------
# persistence
# ---------------------------------------------------------------------------


async def test_add_sensor_persists_to_file(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    store = ConfigStore(path)
    sensor = slider(name="Boiler")

    await store.add_sensor(sensor)

    reloaded = load_config(path)
    assert reloaded == store.config
    assert reloaded.sensors == [sensor]


async def test_update_sensor_persists_patch(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    store = ConfigStore(path)
    sensor = slider()
    await store.add_sensor(sensor)

    await store.update_sensor(sensor.id, {"interval": 5.0, "unit": "F"})

    reloaded = load_config(path)
    assert reloaded == store.config
    assert reloaded.sensors[0].id == sensor.id
    assert reloaded.sensors[0].interval == 5.0
    assert reloaded.sensors[0].unit == "F"
    assert reloaded.sensors[0].value == 22.4  # untouched fields survive


async def test_delete_sensor_persists(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    store = ConfigStore(path)
    sensor = slider()
    await store.add_sensor(sensor)

    await store.delete_sensor(sensor.id)

    assert load_config(path).sensors == []
    assert store.config.sensors == []


async def test_set_broker_persists_patch(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    store = ConfigStore(path)

    await store.set_broker({"host": "mqtt.internal", "port": 8883, "tls": True})

    reloaded = load_config(path)
    assert reloaded == store.config
    assert reloaded.broker.host == "mqtt.internal"
    assert reloaded.broker.port == 8883
    assert reloaded.broker.tls is True


async def test_set_sensor_value_persists_current_value(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    store = ConfigStore(path)
    sensor = slider()
    await store.add_sensor(sensor)

    await store.set_sensor_value(sensor.id, 7.7)

    assert load_config(path).sensors[0].value == 7.7
    assert store.config.sensors[0].value == 7.7


# ---------------------------------------------------------------------------
# sensor ordering
# ---------------------------------------------------------------------------


async def test_reorder_sensors_persists_new_order(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    store = ConfigStore(path)
    a = slider(name="A", topic="a/x")
    b = slider(name="B", topic="b/x")
    c = slider(name="C", topic="c/x")
    for sensor in (a, b, c):
        await store.add_sensor(sensor)

    await store.reorder_sensors([c.id, a.id, b.id])

    reloaded = load_config(path)
    assert reloaded == store.config
    assert [s.id for s in reloaded.sensors] == [c.id, a.id, b.id]


async def test_reorder_sensors_requires_exact_permutation(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    store = ConfigStore(path)
    notifications = subscribe_queue(store)
    a = slider(name="A", topic="a/x")
    b = slider(name="B", topic="b/x")
    c = slider(name="C", topic="c/x")
    for sensor in (a, b, c):
        await store.add_sensor(sensor)
        await next_config(notifications)  # drain add notifications
    bad_sets = [
        [a.id, b.id],                      # missing one
        [a.id, b.id, c.id, uuid.uuid4()],  # extra unknown
        [a.id, a.id, b.id],                # duplicate, missing one
        [uuid.uuid4(), b.id, c.id],        # unknown instead of a
        [],                                # empty
    ]

    for ids in bad_sets:
        with pytest.raises(ValueError):
            await store.reorder_sensors(ids)

    assert notifications.empty()  # no partial state reached subscribers
    reloaded = load_config(path)
    assert [s.id for s in reloaded.sensors] == [a.id, b.id, c.id]  # unchanged


# ---------------------------------------------------------------------------
# change notifications
# ---------------------------------------------------------------------------


async def test_subscriber_fires_with_updated_config_on_every_mutation(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    store = ConfigStore(path)
    notifications = subscribe_queue(store)
    sensor = slider(name="Boiler")

    await store.add_sensor(sensor)
    await store.update_sensor(sensor.id, {"name": "Boiler v2"})
    await store.set_broker({"host": "broker.example.com"})
    await store.set_sensor_value(sensor.id, 33.5)
    await store.delete_sensor(sensor.id)

    added = await next_config(notifications)
    assert added.sensors == [sensor]
    updated = await next_config(notifications)
    assert updated.sensors[0].name == "Boiler v2"
    assert updated.sensors[0].id == sensor.id  # id survives a patch
    broker = await next_config(notifications)
    assert broker.broker.host == "broker.example.com"
    assert broker.sensors[0].name == "Boiler v2"
    valued = await next_config(notifications)
    assert valued.sensors[0].value == 33.5
    deleted = await next_config(notifications)
    assert deleted.sensors == []
    assert notifications.empty()


async def test_raising_subscriber_does_not_break_store(tmp_path: Path) -> None:
    store = ConfigStore(tmp_path / "config.yaml")
    notifications = subscribe_queue(store)

    async def explode(config: AppConfig) -> None:
        raise RuntimeError("boom")

    store.subscribe(explode)

    sensor = slider()
    await store.add_sensor(sensor)  # must not raise

    assert (await next_config(notifications)).sensors == [sensor]


# ---------------------------------------------------------------------------
# concurrency
# ---------------------------------------------------------------------------


async def test_concurrent_set_value_on_different_sensors_both_land(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    store = ConfigStore(path)
    a = slider(name="A", topic="a/x", min=0, max=100, value=10.0)
    b = slider(name="B", topic="b/x", min=0, max=100, value=20.0)
    await store.add_sensor(a)
    await store.add_sensor(b)

    await asyncio.gather(
        store.set_sensor_value(a.id, 11.5), store.set_sensor_value(b.id, 21.5)
    )

    reloaded = load_config(path)
    by_id = {s.id: s.value for s in reloaded.sensors}
    assert by_id[a.id] == 11.5
    assert by_id[b.id] == 21.5


async def test_50_concurrent_value_updates_all_persist(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    store = ConfigStore(path)
    notifications = subscribe_queue(store)
    ids: list[uuid.UUID] = []
    for i in range(50):
        sensor = slider(name=f"sensor-{i}", topic=f"room/s{i}", min=0, max=200, value=float(i))
        await store.add_sensor(sensor)
        ids.append(sensor.id)
    for _ in range(50):  # drain the add-sensor notifications
        await next_config(notifications)
    targets = [float(100 + i) for i in range(50)]

    await asyncio.gather(
        *(store.set_sensor_value(sid, v) for sid, v in zip(ids, targets, strict=True))
    )
    for _ in range(50):  # drain every update notification; the last carries all 50 values
        final = await next_config(notifications)

    reloaded = load_config(path)
    by_id = {s.id: s.value for s in reloaded.sensors}
    assert {s.id: s.value for s in final.sensors} == dict(zip(ids, targets, strict=True))
    assert all(by_id[sid] == v for sid, v in zip(ids, targets, strict=True))


# ---------------------------------------------------------------------------
# error paths
# ---------------------------------------------------------------------------


async def test_delete_then_update_raises_keyerror(tmp_path: Path) -> None:
    store = ConfigStore(tmp_path / "config.yaml")
    sensor = slider()
    await store.add_sensor(sensor)
    await store.delete_sensor(sensor.id)

    with pytest.raises(KeyError):
        await store.update_sensor(sensor.id, {"name": "ghost"})


async def test_delete_unknown_sensor_raises_keyerror(tmp_path: Path) -> None:
    store = ConfigStore(tmp_path / "config.yaml")
    with pytest.raises(KeyError):
        await store.delete_sensor(uuid.uuid4())


async def test_invalid_patch_raises_and_does_not_notify(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    store = ConfigStore(path)
    notifications = subscribe_queue(store)
    sensor = slider()
    await store.add_sensor(sensor)
    await next_config(notifications)  # drain the add notification

    with pytest.raises(ValidationError):
        await store.update_sensor(sensor.id, {"interval": 0.0})

    assert notifications.empty()  # no partial state reached subscribers
    reloaded = load_config(path)
    assert reloaded == store.config
    assert reloaded.sensors[0].interval == 1.0  # unchanged on disk


async def test_invalid_set_sensor_value_raises_and_does_not_persist(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    store = ConfigStore(path)
    sensor = slider()
    await store.add_sensor(sensor)

    with pytest.raises(ValidationError):
        await store.set_sensor_value(sensor.id, 99.9)  # outside [0, 40]

    assert load_config(path).sensors[0].value == 22.4  # unchanged on disk
