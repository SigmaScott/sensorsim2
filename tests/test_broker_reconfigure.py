"""Tests for runtime broker reconfiguration (no broker required).

Covers the bug where a broker change in the UI / ``config.yaml`` updated the
persisted config but never reached the live MQTT client: ``reconfigure`` on
:class:`MQTTManager` / :class:`_DeferredMQTT` and the store watcher
``_broker_delta_watcher`` that drives it. ``aiomqtt.Client`` is patched with a
recorder and ``ssl.create_default_context`` where needed, so no network access
is required.
"""

from __future__ import annotations

import asyncio
import ssl

import aiomqtt
import pytest

from app.config import AppConfig
from app.main import _DeferredMQTT, _broker_delta_watcher
from app.mqtt import MQTTManager

_ClientKwargs = dict[str, object]


class _FakeClient:
    """Context-manager stand-in for aiomqtt.Client whose ``messages`` never ends.

    Lets the manager's connect loop run (``async with`` + ``async for``) against
    a fake until the task is cancelled by ``stop()`` / ``reconfigure()``.
    """

    def __init__(self, hostname: str, port: int, **kwargs: object) -> None:
        self.hostname = hostname
        self.port = port
        self.kwargs = kwargs
        self.entered = False

    async def __aenter__(self) -> _FakeClient:
        self.entered = True
        return self

    async def __aexit__(self, *exc: object) -> bool:
        self.entered = False
        return False

    @property
    def messages(self) -> object:
        return _empty_stream()


async def _empty_stream() -> object:
    while True:
        await asyncio.sleep(3600)
        yield None


def _patch_client(monkeypatch: pytest.MonkeyPatch) -> list[_FakeClient]:
    """Replace aiomqtt.Client with a fake that records every construction."""
    built: list[_FakeClient] = []

    def fake_client(hostname: str, port: int, **kwargs: object) -> _FakeClient:
        client = _FakeClient(hostname, port, **kwargs)
        built.append(client)
        return client

    monkeypatch.setattr(aiomqtt, "Client", fake_client)
    return built


def _patch_ssl_context(
    monkeypatch: pytest.MonkeyPatch, calls: list[_ClientKwargs]
) -> None:
    def fake_create_default_context(**kwargs: object) -> ssl.SSLContext:
        calls.append(kwargs)
        return ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)

    monkeypatch.setattr(ssl, "create_default_context", fake_create_default_context)


@pytest.mark.asyncio
async def test_reconfigure_rebuilds_client_with_new_params(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """reconfigure() tears down the old client and builds one for the new broker."""
    built = _patch_client(monkeypatch)
    ssl_calls: list[_ClientKwargs] = []
    _patch_ssl_context(monkeypatch, ssl_calls)

    statuses: list[str] = []
    manager = MQTTManager("localhost", 1883)
    manager.subscribe(statuses.append)
    manager.start()
    try:
        assert built[0].hostname == "localhost"
        assert built[0].port == 1883

        await manager.reconfigure(
            "192.168.1.50", 8883, username="user", password="pass", tls=True
        )

        # The old client was replaced by a new one with the new parameters.
        assert len(built) == 2
        assert built[1].hostname == "192.168.1.50"
        assert built[1].port == 8883
        assert built[1].kwargs["username"] == "user"
        assert built[1].kwargs["password"] == "pass"
        assert isinstance(built[1].kwargs["tls_context"], ssl.SSLContext)
        # The manager re-enters the connect loop against the new broker.
        await asyncio.sleep(0.05)
        assert built[1].entered
        assert statuses[-1] == "connected"
    finally:
        await manager.stop()


@pytest.mark.asyncio
async def test_deferred_reconfigure_before_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A broker change before the loop starts updates the args used at build."""
    built = _patch_client(monkeypatch)

    deferred = _DeferredMQTT("localhost", 1883)
    await deferred.reconfigure("192.168.1.50", 8883, username="user", password="pass")

    deferred.start()
    try:
        assert built[0].hostname == "192.168.1.50"
        assert built[0].port == 8883
        assert built[0].kwargs["username"] == "user"
        assert built[0].kwargs["password"] == "pass"
    finally:
        await deferred.stop()


@pytest.mark.asyncio
async def test_broker_delta_watcher_reconfigures_only_on_change(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The watcher reconfigures the live client only when the broker actually changed."""
    built = _patch_client(monkeypatch)
    calls: list[tuple[tuple[object, ...], _ClientKwargs]] = []

    class RecordingDeferred:
        async def reconfigure(self, *args: object, **kwargs: object) -> None:
            calls.append((args, kwargs))

    initial = AppConfig()  # default broker: localhost:1883, no auth
    watcher = _broker_delta_watcher(RecordingDeferred(), initial)  # type: ignore[arg-type]

    changed = initial.model_copy(
        update={
            "broker": initial.broker.model_copy(
                update={"host": "192.168.1.50", "username": "user", "password": "pass"}
            )
        }
    )

    # When: the broker changes, the live client is reconfigured once.
    await watcher(changed)
    assert len(calls) == 1
    args, kwargs = calls[0]
    assert args == ("192.168.1.50", 1883)
    assert kwargs["username"] == "user"
    assert kwargs["password"] == "pass"

    # And: a repeat notification with the same broker does nothing.
    await watcher(changed)
    assert len(calls) == 1

    # And: sensor-only changes do not touch the broker connection.
    sensor_change = changed.model_copy(
        update={
            "sensors": [
                {
                    "id": "d06c0727-9cea-46a4-aeaf-1e8cc00bba7b",
                    "name": "s",
                    "type": "slider",
                    "topic": "t",
                    "interval": 5.0,
                    "min": 0,
                    "max": 10,
                    "step": 1,
                }
            ]
        }
    )
    await watcher(sensor_change)
    assert len(calls) == 1
