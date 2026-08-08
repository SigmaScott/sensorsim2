"""Integration tests for :mod:`app.mqtt` against a real MQTT broker.

Marked ``@pytest.mark.integration``; skipped automatically when no broker is
reachable (see the ``mqtt_broker`` fixture in ``tests/conftest.py``). The
broker target comes from ``SENSOR_SIM_TEST_BROKER`` (default ``localhost:1883``).
"""

import asyncio
import shutil
import subprocess
import uuid

import aiomqtt
import pytest

from app.mqtt import MQTTManager

# Docker container that hosts the QA broker (see plan todo 4 / todo 11).
_BROKER_CONTAINER = "sim-mosq"


def _broker_split(broker: str) -> tuple[str, int]:
    """Split a ``host:port`` string into ``(host, port)``."""
    host, _, port = broker.partition(":")
    return host, int(port or "1883")


async def _wait_for_status(
    statuses: asyncio.Queue[str], expected: set[str], timeout: float
) -> str:
    """Consume status events until one of ``expected`` arrives or the timeout expires."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        remaining = deadline - loop.time()
        if remaining <= 0:
            raise TimeoutError(
                f"timed out after {timeout}s waiting for a status in {expected!r}"
            )
        status = await asyncio.wait_for(statuses.get(), timeout=remaining)
        if status in expected:
            return status


def _docker_container_running(container: str) -> bool:
    """Return whether the named docker container is currently running."""
    if shutil.which("docker") is None:
        return False
    result = subprocess.run(
        ["docker", "ps", "--filter", f"name=^{container}$", "--format", "{{.Names}}"],
        capture_output=True,
        text=True,
    )
    return result.returncode == 0 and container in result.stdout


def _docker_stop(container: str) -> None:
    subprocess.run(["docker", "stop", container], check=True, capture_output=True)


def _docker_start(container: str) -> None:
    subprocess.run(["docker", "start", container], check=True, capture_output=True)


@pytest.mark.integration
async def test_publish_received_by_subscriber(mqtt_broker: str) -> None:
    """Given a subscriber on a random topic, publishing "22.4" delivers it."""
    host, port = _broker_split(mqtt_broker)
    topic = f"sensorsim/test/{uuid.uuid4().hex}"

    received: asyncio.Queue[bytes] = asyncio.Queue()
    subscribed = asyncio.Event()

    async def listen() -> None:
        async with aiomqtt.Client(host, port) as client:
            await client.subscribe(topic)
            subscribed.set()
            async for message in client.messages:
                received.put_nowait(message.payload)

    listener = asyncio.create_task(listen())
    statuses: asyncio.Queue[str] = asyncio.Queue()
    manager = MQTTManager(host, port)
    manager.subscribe(statuses.put_nowait)
    manager.start()
    try:
        # When: the subscriber is ready and the manager is connected.
        await asyncio.wait_for(subscribed.wait(), timeout=10)
        await _wait_for_status(statuses, {"connected"}, timeout=10)
        await manager.publish(topic, "22.4")
        # Then: the subscriber receives exactly "22.4".
        payload = await asyncio.wait_for(received.get(), timeout=10)
        assert payload.decode() == "22.4"
        print(f"received payload: {payload.decode()!r} on topic {topic}")
    finally:
        await manager.stop()
        listener.cancel()
        await asyncio.gather(listener, return_exceptions=True)


@pytest.mark.integration
async def test_status_sequence_on_broker_restart(mqtt_broker: str) -> None:
    """connected -> (broker stopped) reconnecting -> (broker restarted) connected.

    Requires docker control over the broker container ``sim-mosq``; skipped
    otherwise. Stopping/starting the broker exercises the manager's reconnect
    loop and asserts the observed status sequence plus a successful publish
    after reconnection.
    """
    host, port = _broker_split(mqtt_broker)
    if not await asyncio.to_thread(_docker_container_running, _BROKER_CONTAINER):
        pytest.skip(
            "broker-restart scenario requires a running docker container "
            f"named {_BROKER_CONTAINER!r}"
        )

    observed: list[str] = []
    statuses: asyncio.Queue[str] = asyncio.Queue()
    manager = MQTTManager(host, port)
    manager.subscribe(statuses.put_nowait)
    manager.start()
    try:
        observed.append(await _wait_for_status(statuses, {"connected"}, timeout=10))

        # Given: the broker is stopped while the manager is connected.
        await asyncio.to_thread(_docker_stop, _BROKER_CONTAINER)
        down_status = await _wait_for_status(
            statuses, {"reconnecting", "disconnected"}, timeout=30
        )
        observed.append(down_status)

        # When: the broker comes back, the manager must reconnect and publish.
        await asyncio.to_thread(_docker_start, _BROKER_CONTAINER)
        observed.append(await _wait_for_status(statuses, {"connected"}, timeout=60))
        topic = f"sensorsim/test/{uuid.uuid4().hex}"
        await manager.publish(topic, "22.4")  # must not raise while connected
        print(f"observed status sequence: {observed}")
    finally:
        await manager.stop()
