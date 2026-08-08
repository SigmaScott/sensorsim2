"""Test fixtures for the sensor-simulator project."""

import os
import socket
from collections.abc import Iterator

import pytest

_BROKER_ENV_VAR = "SENSOR_SIM_TEST_BROKER"
_DEFAULT_BROKER = "localhost:1883"


def _broker_address() -> str:
    """Return the integration-test broker target from the environment."""
    return os.environ.get(_BROKER_ENV_VAR, _DEFAULT_BROKER)


def _broker_reachable(address: str) -> bool:
    """Return whether the broker at ``host:port`` accepts TCP connections."""
    host, _, port = address.partition(":")
    try:
        with socket.create_connection((host, int(port or "1883")), timeout=1.0):
            return True
    except OSError:
        return False


@pytest.fixture
def mqtt_broker() -> Iterator[str]:
    """Yield the broker address, skipping the test when no broker is reachable.

    Integration tests are skipped unless an MQTT broker accepts connections at
    the address in ``SENSOR_SIM_TEST_BROKER`` (default ``localhost:1883``), so
    the same tests work against the docker mosquitto or a real broker.
    """
    address = _broker_address()
    if not _broker_reachable(address):
        pytest.skip(f"MQTT broker at {address} is not reachable")
    yield address
