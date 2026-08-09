"""Pydantic config models and atomic YAML load/save for the sensor-simulator.

Owns the locked schema from the work plan: one global ``BrokerConfig`` plus a
list of ``SensorConfig`` discriminated by ``type`` (slider | switch | byte).
File I/O is intentionally minimal and atomic: the only writes happen in
``save_config`` (temp file in the same directory + ``os.replace``).
"""

from __future__ import annotations

import os
import tempfile
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal, Union

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)


class BrokerConfig(BaseModel):
    """Single global MQTT broker configuration (no per-sensor overrides)."""

    model_config = ConfigDict(extra="forbid")

    host: str = "localhost"
    port: int = Field(default=1883, ge=1, le=65535)
    username: str | None = None  # null = anonymous
    password: str | None = None
    tls: bool = False
    ca_cert: str | None = None  # optional CA cert path


class _SensorBase(BaseModel):
    """Fields shared by every sensor type."""

    model_config = ConfigDict(extra="forbid", validation_assignment=True)

    id: uuid.UUID = Field(default_factory=uuid.uuid4, frozen=True)  # server-generated, immutable
    name: str
    topic: str
    interval: float = Field(default=1.0, ge=0.1)  # seconds, min 0.1
    payload_mode: Literal["number", "template"] = "number"
    template: str | None = None  # only when payload_mode == "template"
    enabled: bool = True

    @field_validator("topic")
    @classmethod
    def _validate_topic(cls, topic: str) -> str:
        if not topic or not topic.strip():
            raise ValueError("topic must be a non-empty string")
        if "+" in topic or "#" in topic:
            raise ValueError("topic must not contain MQTT wildcards '+' or '#'")
        if topic.startswith("/") or topic.endswith("/"):
            raise ValueError("topic must not start or end with '/'")
        return topic.strip()

    @model_validator(mode="after")
    def _validate_template(self) -> _SensorBase:
        if self.payload_mode == "template":
            if self.template is None:
                raise ValueError("template is required when payload_mode is 'template'")
            if "{{value}}" not in self.template:
                raise ValueError("template must contain the '{{value}}' placeholder")
        elif self.template is not None:
            raise ValueError("template is only allowed when payload_mode is 'template'")
        return self


class SliderConfig(_SensorBase):
    """Continuous sensor: value is a float in [min, max], payload rounded to step decimals."""

    type: Literal["slider"] = "slider"
    min: float
    max: float
    step: float = Field(default=1.0, gt=0)
    unit: str | None = None  # display-only, never in the payload
    orientation: Literal["horizontal", "vertical"] = "horizontal"
    value: float | None = None  # persisted current value; defaults to min

    @model_validator(mode="after")
    def _validate_slider(self) -> SliderConfig:
        if self.min >= self.max:
            raise ValueError("slider min must be less than max")
        if self.value is None:
            self.value = self.min
        elif self.value < self.min or self.value > self.max:
            raise ValueError(
                f"slider value {self.value} must be between min {self.min} and max {self.max}"
            )
        else:
            #: The value must lie on the step grid (min + n*step); otherwise the
            #: range input and JS display silently round it (e.g. 12.5 with
            #: step 1.0 renders as 13). Reject loudly instead of corrupting.
            steps = (Decimal(str(self.value)) - Decimal(str(self.min))) / Decimal(str(self.step))
            if steps != steps.to_integral_value():
                raise ValueError(
                    f"slider value {self.value} is not on the step grid "
                    f"(min {self.min} + n*{self.step}); set step to a value that "
                    f"divides the offset, e.g. 0.5 for decimal values"
                )
        return self


class SwitchConfig(_SensorBase):
    """Discrete on/off sensor: value must equal on_payload or off_payload."""

    type: Literal["switch"] = "switch"
    on_payload: str = "1"
    off_payload: str = "0"
    value: str | None = None  # persisted current value; defaults to on_payload

    @model_validator(mode="after")
    def _validate_switch(self) -> SwitchConfig:
        if self.value is None:
            self.value = self.on_payload
        if self.value not in (self.on_payload, self.off_payload):
            raise ValueError(
                f"switch value must be either on_payload {self.on_payload!r}"
                f" or off_payload {self.off_payload!r}"
            )
        return self


class ByteConfig(_SensorBase):
    """8-bit sensor: value int 0-255, payload is the decimal string of the value.

    ``bit_labels`` holds one optional display label per bit, MSB first —
    index 0 is bit 7, index 7 is bit 0. Purely cosmetic (never in the payload).
    """

    type: Literal["byte"] = "byte"
    value: int = Field(default=0, ge=0, le=255)
    bit_labels: list[str] = Field(default_factory=lambda: [""] * 8, min_length=8, max_length=8)


SensorConfig = Annotated[
    Union[SliderConfig, SwitchConfig, ByteConfig],
    Field(discriminator="type"),
]


class AppConfig(BaseModel):
    """Top-level config: one broker + a list of typed sensors."""

    model_config = ConfigDict(extra="forbid")

    broker: BrokerConfig = Field(default_factory=BrokerConfig)
    sensors: list[SensorConfig] = Field(default_factory=list)


DEFAULT_CONFIG = AppConfig()


def format_value(value: float, step: float) -> str:
    """Format a slider value rounded to the step's decimals, trailing zeros stripped.

    Examples: ``format_value(3.3000000000000003, 0.1) == "3.3"``,
    ``format_value(3.0, 0.1) == "3"``.
    """
    decimals = max(0, -Decimal(str(step)).as_tuple().exponent)
    text = f"{round(value, decimals):.{decimals}f}"
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return "0" if text == "-0" else text


def load_config(path: str | Path) -> AppConfig:
    """Load the config from ``path``, creating the default config file when missing.

    Raises :class:`pydantic.ValidationError` both for malformed YAML and for
    schema-invalid content.
    """
    p = Path(path)
    if not p.exists():
        save_config(p, DEFAULT_CONFIG)
    try:
        with p.open("r", encoding="utf-8") as fh:
            data = yaml.safe_load(fh)
    except yaml.YAMLError as exc:
        raise ValidationError.from_exception_data(
            "AppConfig",
            [
                {
                    "type": "value_error",
                    "loc": ("config",),
                    "msg": f"config file {p} is not valid YAML: {exc}",
                    "input": str(p),
                    "ctx": {"error": ValueError(f"config file {p} is not valid YAML: {exc}")},
                }
            ],
        ) from exc
    if data is None:
        data = {}
    return AppConfig.model_validate(data)


def save_config(path: str | Path, cfg: AppConfig) -> None:
    """Atomically write ``cfg`` to ``path`` (temp file in same dir + ``os.replace``)."""
    p = Path(path)
    payload = yaml.safe_dump(cfg.model_dump(mode="json"), sort_keys=False, allow_unicode=True)
    p.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(p.parent), prefix=f".{p.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(payload)
        os.replace(tmp_name, p)
    except BaseException:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise
