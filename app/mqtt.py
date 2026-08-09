"""MQTT client manager with automatic reconnection and status events.

Wraps aiomqtt's reusable :class:`aiomqtt.Client` in a background connect loop
that follows the reconnect shape from aiomqtt's official docs ("Reconnection"
and "Alongside FastAPI & Co."): enter the client context manager inside a
``while True`` loop, catch :class:`aiomqtt.MqttError` on connection loss, and
back off exponentially (1s, 2s, 4s ... capped at 30s) plus a random jitter of
up to 1s between attempts.

Status events (``"connected"``, ``"reconnecting"``, ``"disconnected"``) are
pushed to subscribers on every connection-state change. Publishing is QoS 0 /
non-retained by locked default; there are no QoS or retained configuration
knobs (plan guardrail).
"""

from __future__ import annotations

import asyncio
import random
import ssl
from collections.abc import Callable

import aiomqtt

# Exponential backoff schedule: 1s, 2s, 4s, ... capped at 30s.
_BASE_BACKOFF: float = 1.0
_MAX_BACKOFF: float = 30.0
# Random jitter (in seconds) added to every retry delay.
_MAX_JITTER: float = 1.0

StatusCallback = Callable[[str], None]


class MQTTManager:
    """Publish-only MQTT client that keeps its connection alive in the background.

    Args:
        hostname: The MQTT broker hostname or IP address.
        port: The MQTT broker port.
        username: Optional username for broker authentication.
        password: Optional password for broker authentication.
        tls: When True, connect over TLS with an :class:`ssl.SSLContext` built
            via ``ssl.create_default_context``; when False (the default),
            connect over plain TCP with no ``tls_context``.
        ca_cert: Optional CA certificate file path, passed as ``cafile`` when
            building the TLS context; only used when ``tls`` is True.
    """

    def __init__(
        self,
        hostname: str,
        port: int = 1883,
        *,
        username: str | None = None,
        password: str | None = None,
        tls: bool = False,
        ca_cert: str | None = None,
    ) -> None:
        client_kwargs: dict[str, object] = {
            "username": username,
            "password": password,
        }
        if tls:
            # TLS toggle: build the SSLContext here (loop-independent) and hand
            # it to aiomqtt so the toggle actually applies to the connection.
            client_kwargs["tls_context"] = (
                ssl.create_default_context(cafile=ca_cert)
                if ca_cert is not None
                else ssl.create_default_context()
            )
        self._client = aiomqtt.Client(hostname, port, **client_kwargs)
        self._subscribers: list[StatusCallback] = []
        self._status = "disconnected"
        self._task: asyncio.Task[None] | None = None
        self._backoff = _BASE_BACKOFF

    @property
    def status(self) -> str:
        """Current connection status: ``"connected"``, ``"reconnecting"`` or ``"disconnected"``."""
        return self._status

    def subscribe(self, callback: StatusCallback) -> None:
        """Register a callback invoked with each status event.

        Callbacks run inside the event loop and must not block; use an
        ``asyncio.Queue.put_nowait`` or similar to hand events to consumers.
        """
        self._subscribers.append(callback)

    def start(self) -> asyncio.Task[None]:
        """Start the background connect/reconnect loop.

        Returns the running task. No-op when a loop is already active.
        """
        if self._task is not None and not self._task.done():
            return self._task
        self._task = asyncio.create_task(self._connect_loop())
        return self._task

    async def stop(self) -> None:
        """Cancel the connect loop, disconnect, and emit a final ``"disconnected"`` event."""
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            # Cleanup path: never raise, even if the loop ended with an error.
            await asyncio.gather(task, return_exceptions=True)
        self._set_status("disconnected")

    async def reconfigure(
        self,
        hostname: str,
        port: int = 1883,
        *,
        username: str | None = None,
        password: str | None = None,
        tls: bool = False,
        ca_cert: str | None = None,
    ) -> None:
        """Stop the current connection and reconnect with new broker parameters.

        Subscribers are preserved across the switch. The status sequence
        emitted is ``"disconnected"`` (old client torn down) followed by
        ``"connected"`` or ``"reconnecting"`` depending on the new broker.
        """
        await self.stop()
        client_kwargs: dict[str, object] = {
            "username": username,
            "password": password,
        }
        if tls:
            client_kwargs["tls_context"] = (
                ssl.create_default_context(cafile=ca_cert)
                if ca_cert is not None
                else ssl.create_default_context()
            )
        self._client = aiomqtt.Client(hostname, port, **client_kwargs)
        self._backoff = _BASE_BACKOFF
        self.start()

    async def publish(
        self, topic: str, payload_str: str, qos: int = 0, retain: bool = False
    ) -> None:
        """Publish ``payload_str`` to ``topic`` (QoS 0, non-retained).

        Raises :class:`aiomqtt.MqttError` when the client is not connected, so
        callers (e.g. the engine) can treat the attempt as dropped.
        """
        if self._status != "connected":
            raise aiomqtt.MqttError("MQTT client is not connected")
        await self._client.publish(topic, payload_str, qos=qos, retain=retain)

    async def _connect_loop(self) -> None:
        """Connect, hold the connection, and reconnect with exponential backoff."""
        while True:
            try:
                async with self._client:
                    self._backoff = _BASE_BACKOFF
                    self._set_status("connected")
                    # Wait on the message stream: it raises MqttError as soon as
                    # the connection drops, even while the client is otherwise idle.
                    async for _ in self._client.messages:
                        pass
            except asyncio.CancelledError:
                raise
            except aiomqtt.MqttError:
                # Connection refused or lost; fall through to the backoff below.
                pass
            self._set_status("reconnecting")
            delay = self._backoff + random.uniform(0, _MAX_JITTER)
            try:
                await asyncio.sleep(delay)
            except asyncio.CancelledError:
                raise
            self._backoff = min(self._backoff * 2, _MAX_BACKOFF)

    def _set_status(self, status: str) -> None:
        if status == self._status:
            return
        self._status = status
        for callback in self._subscribers:
            callback(status)
