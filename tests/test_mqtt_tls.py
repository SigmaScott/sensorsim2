"""Unit tests for :class:`MQTTManager` TLS construction (no broker required).

These tests patch :func:`aiomqtt.Client` and :func:`ssl.create_default_context`
so no network access is needed: they only assert how the manager wires the
``tls`` / ``ca_cert`` knobs into the ``aiomqtt.Client(..., tls_context=...)``
call. The default (``tls=False``) must stay plain TCP — no ``tls_context``
passed at all.
"""

from __future__ import annotations

import ssl

import aiomqtt
import pytest

from app.mqtt import MQTTManager

_ClientKwargs = dict[str, object]


def _patch_client(
    monkeypatch: pytest.MonkeyPatch, captured: dict[str, _ClientKwargs]
) -> None:
    """Replace aiomqtt.Client with a recorder that stores the constructor kwargs."""

    def fake_client(*args: object, **kwargs: object) -> None:
        captured["kwargs"] = kwargs

    monkeypatch.setattr(aiomqtt, "Client", fake_client)


def _patch_ssl_context(
    monkeypatch: pytest.MonkeyPatch, calls: list[_ClientKwargs]
) -> None:
    """Replace ssl.create_default_context, recording each call's kwargs."""

    def fake_create_default_context(**kwargs: object) -> ssl.SSLContext:
        calls.append(kwargs)
        return ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)

    monkeypatch.setattr(ssl, "create_default_context", fake_create_default_context)


def test_tls_false_builds_plain_tcp_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Given tls=False (the default), the client is built without tls_context."""
    captured: dict[str, _ClientKwargs] = {}
    _patch_client(monkeypatch, captured)

    MQTTManager("localhost", 1883)

    assert "tls_context" not in captured["kwargs"]


def test_tls_true_without_ca_cert_uses_default_ssl_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Given tls=True without a CA cert, a default SSLContext is passed."""
    captured: dict[str, _ClientKwargs] = {}
    ssl_calls: list[_ClientKwargs] = []
    _patch_client(monkeypatch, captured)
    _patch_ssl_context(monkeypatch, ssl_calls)

    MQTTManager("localhost", 8883, tls=True)

    assert ssl_calls == [{}]  # create_default_context called with no cafile
    assert isinstance(captured["kwargs"]["tls_context"], ssl.SSLContext)


def test_tls_true_with_ca_cert_uses_cafile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Given tls=True with a CA cert path, the context is built with cafile=."""
    captured: dict[str, _ClientKwargs] = {}
    ssl_calls: list[_ClientKwargs] = []
    _patch_client(monkeypatch, captured)
    _patch_ssl_context(monkeypatch, ssl_calls)

    MQTTManager("localhost", 8883, tls=True, ca_cert="/tmp/ca.pem")

    assert ssl_calls == [{"cafile": "/tmp/ca.pem"}]
    assert isinstance(captured["kwargs"]["tls_context"], ssl.SSLContext)
