"""WebSocket hub: live-connection registry and broadcast fan-out.

The hub owns the set of open websocket connections and the heartbeat task. It
knows nothing about the event protocol: callers broadcast fully-formed JSON
message dicts (snapshot, sensor deltas, mqtt status, publish acks). Sending to
a dead socket drops the socket — ``broadcast`` never raises. The heartbeat
pings every ``heartbeat_interval`` seconds, pruning sockets whose send fails.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

from fastapi import WebSocket


class Hub:
    """Fan-out hub for websocket clients.

    Args:
        heartbeat_interval: Seconds between heartbeat pings; tests inject a tiny
            value to exercise the heartbeat without waiting the 30s default.
    """

    def __init__(self, heartbeat_interval: float = 30.0) -> None:
        self._sockets: set[WebSocket] = set()
        self._heartbeat_interval = heartbeat_interval
        self._heartbeat_task: asyncio.Task[None] | None = None
        #: The app event loop, captured at ``start()`` so sync callbacks running
        #: in other threads can hand broadcasts to it via ``run_coroutine_threadsafe``.
        self._loop: asyncio.AbstractEventLoop | None = None

    @property
    def loop(self) -> asyncio.AbstractEventLoop | None:
        """The event loop the hub's tasks run on (``None`` before ``start()``)."""
        return self._loop

    async def connect(self, websocket: WebSocket) -> None:
        """Accept ``websocket`` and register it in the hub."""
        await websocket.accept()
        self._sockets.add(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        """Unregister ``websocket`` (idempotent)."""
        self._sockets.discard(websocket)

    def start(self) -> None:
        """Start the heartbeat task (idempotent), capturing the app loop."""
        self._loop = asyncio.get_running_loop()
        if self._heartbeat_task is None or self._heartbeat_task.done():
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    async def broadcast(self, message: dict[str, Any]) -> None:
        """Send ``message`` to every connected socket, dropping dead ones."""
        if not self._sockets:
            return
        text = json.dumps(message)
        for websocket in list(self._sockets):
            try:
                await websocket.send_text(text)
            except Exception:
                # Dead socket: the client is gone or the send failed. Drop it so
                # it can never block or break a future broadcast.
                self._sockets.discard(websocket)

    async def close(self) -> None:
        """Cancel the heartbeat and close every socket; idempotent."""
        task, self._heartbeat_task = self._heartbeat_task, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        for websocket in list(self._sockets):
            try:
                await websocket.close()
            except Exception:
                # Closing an already-gone socket must not block shutdown.
                pass
        self._sockets.clear()

    async def _heartbeat_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(self._heartbeat_interval)
                await self.broadcast({"type": "ping"})
        except asyncio.CancelledError:
            raise
