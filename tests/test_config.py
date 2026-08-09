"""Tests for app/config.py: pydantic config models + atomic YAML load/save."""

from __future__ import annotations

import uuid

import pytest
import yaml
from pydantic import ValidationError

from app.config import (
    AppConfig,
    BrokerConfig,
    ByteConfig,
    SliderConfig,
    SwitchConfig,
    format_value,
    load_config,
    save_config,
)


def slider(**overrides: object) -> dict[str, object]:
    """A valid slider sensor dict; override fields via keyword args."""
    data: dict[str, object] = {
        "type": "slider",
        "name": "Temperature",
        "topic": "room/temp",
        "min": 0.0,
        "max": 40.0,
        "step": 0.1,
        "unit": "C",
        "value": 22.4,
    }
    data.update(overrides)
    return data


# ---------------------------------------------------------------------------
# load / save roundtrip
# ---------------------------------------------------------------------------


def test_roundtrip_load_save_load(tmp_path) -> None:
    path = tmp_path / "config.yaml"
    cfg = AppConfig(
        broker=BrokerConfig(
            host="mqtt.example.com",
            port=8883,
            username="alice",
            password="secret",
            tls=True,
            ca_cert="/certs/ca.pem",
        ),
        sensors=[
            SliderConfig(name="temp", topic="a/b", min=0, max=40, step=0.1, unit="C", value=22.4),
            SwitchConfig(name="power", topic="c/d", on_payload="ON", off_payload="OFF", value="ON"),
            ByteConfig(name="flags", topic="e/f", value=204),
        ],
    )
    save_config(path, cfg)
    loaded = load_config(path)
    assert loaded == cfg
    assert loaded.broker.host == "mqtt.example.com"
    assert loaded.broker.port == 8883
    assert loaded.broker.username == "alice"
    assert loaded.broker.tls is True


def test_roundtrip_preserves_sensor_ids(tmp_path) -> None:
    path = tmp_path / "config.yaml"
    sensor_id = uuid.uuid4()
    cfg = AppConfig(
        sensors=[
            SliderConfig(id=sensor_id, name="temp", topic="a/b", min=0, max=10),
        ]
    )
    save_config(path, cfg)
    loaded = load_config(path)
    assert loaded.sensors[0].id == sensor_id


# ---------------------------------------------------------------------------
# default file creation
# ---------------------------------------------------------------------------


def test_default_config_created_when_missing(tmp_path) -> None:
    path = tmp_path / "config.yaml"
    assert not path.exists()
    cfg = load_config(path)
    assert path.exists()
    assert cfg.broker.host == "localhost"
    assert cfg.broker.port == 1883
    assert cfg.broker.username is None
    assert cfg.broker.password is None
    assert cfg.broker.tls is False
    assert cfg.broker.ca_cert is None
    assert cfg.sensors == []
    # the written file itself is a valid config
    assert load_config(path) == cfg


def test_default_file_content_matches_locked_schema(tmp_path) -> None:
    path = tmp_path / "config.yaml"
    load_config(path)
    text = path.read_text(encoding="utf-8")
    assert "localhost" in text
    assert "1883" in text
    assert "sensors: []" in text


# ---------------------------------------------------------------------------
# malformed YAML
# ---------------------------------------------------------------------------


def test_malformed_yaml_raises_validation_error(tmp_path) -> None:
    path = tmp_path / "config.yaml"
    path.write_text("broker: [unclosed\nsensors: []\n", encoding="utf-8")
    with pytest.raises(ValidationError) as excinfo:
        load_config(path)
    assert "YAML" in str(excinfo.value)


def test_non_dict_yaml_raises_validation_error(tmp_path) -> None:
    path = tmp_path / "config.yaml"
    path.write_text("- just\n- a\n- list\n", encoding="utf-8")
    with pytest.raises(ValidationError):
        load_config(path)


# ---------------------------------------------------------------------------
# defaults per type
# ---------------------------------------------------------------------------


def test_sensor_id_generated_and_immutable() -> None:
    s = SliderConfig(name="t", topic="a/b", min=0, max=10)
    assert isinstance(s.id, uuid.UUID)
    assert s.id.version == 4
    with pytest.raises(ValidationError):
        s.id = uuid.uuid4()


def test_slider_defaults() -> None:
    s = SliderConfig(name="t", topic="a/b", min=5, max=10)
    assert s.step == 1.0
    assert s.unit is None
    assert s.value == 5  # defaults to min
    assert s.enabled is True
    assert s.payload_mode == "number"
    assert s.template is None
    assert s.interval == 1.0


def test_switch_defaults() -> None:
    s = SwitchConfig(name="p", topic="a/b")
    assert s.on_payload == "1"
    assert s.off_payload == "0"
    assert s.value == "1"  # defaults to on_payload


def test_byte_defaults() -> None:
    s = ByteConfig(name="b", topic="a/b")
    assert s.value == 0
    assert s.bit_labels == [""] * 8


def test_slider_orientation_defaults_to_horizontal() -> None:
    s = SliderConfig(name="b", topic="a/b", min=0, max=10)
    assert s.orientation == "horizontal"


def test_byte_bit_labels_accepted_and_roundtripped() -> None:
    labels = ["door", "window", "", "", "", "", "", "alarm"]
    cfg = AppConfig.model_validate(
        {"sensors": [{"type": "byte", "name": "b", "topic": "x", "bit_labels": labels}]}
    )
    assert cfg.sensors[0].bit_labels == labels


def test_broker_defaults() -> None:
    b = BrokerConfig()
    assert b.host == "localhost"
    assert b.port == 1883
    assert b.username is None
    assert b.tls is False


# ---------------------------------------------------------------------------
# validator rejections
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "sensor_dict",
    [
        slider(min=10, max=5),  # min >= max
        slider(min=0, max=10, step=0),  # step <= 0
        slider(min=0, max=10, step=-0.5),  # step < 0
        slider(min=0, max=10, interval=0.05),  # interval < 0.1
        slider(min=0, max=10, interval=0),  # interval < 0.1
        slider(topic=""),  # empty topic
        slider(topic="   "),  # whitespace-only topic
        slider(topic="a/+/b"),  # wildcard +
        slider(topic="a/#"),  # wildcard #
        slider(topic="/a/b"),  # leading slash
        slider(topic="a/b/"),  # trailing slash
        slider(payload_mode="template", template="hello"),  # template missing {{value}}
        slider(payload_mode="template"),  # template required when mode is template
        slider(payload_mode="number", template="{'v': {{value}}}"),  # template only in template mode
        slider(min=0, max=10, value=15),  # slider value above max
        slider(min=0, max=10, value=-3),  # slider value below min
        {"type": "byte", "name": "b", "topic": "x", "value": 256},  # byte > 255
        {"type": "byte", "name": "b", "topic": "x", "value": -1},  # byte < 0
        {  # switch value not in {on_payload, off_payload}
            "type": "switch",
            "name": "s",
            "topic": "x",
            "value": "maybe",
        },
        {  # extra field on a byte sensor
            "type": "byte",
            "name": "b",
            "topic": "x",
            "min": 1,
        },
        slider(min=0, max=10, orientation="diagonal"),  # orientation must be horizontal|vertical
        {  # bit_labels must be exactly 8 entries
            "type": "byte",
            "name": "b",
            "topic": "x",
            "bit_labels": ["a"] * 7,
        },
        slider(min=0, max=14.4, step=1.0, value=12.5),  # 12.5 not on 1.0 step grid
        slider(min=0, max=10, step=1.0, value=3.3),  # decimal not on integer step grid
    ],
    ids=[
        "min_gte_max",
        "step_zero",
        "step_negative",
        "interval_below_0.1",
        "interval_zero",
        "topic_empty",
        "topic_whitespace",
        "topic_wildcard_plus",
        "topic_wildcard_hash",
        "topic_leading_slash",
        "topic_trailing_slash",
        "template_missing_placeholder",
        "template_required_in_template_mode",
        "template_not_allowed_in_number_mode",
        "slider_value_above_max",
        "slider_value_below_min",
        "byte_above_255",
        "byte_below_0",
        "switch_value_not_on_off",
        "byte_extra_field",
        "slider_bad_orientation",
        "byte_wrong_bit_labels_length",
        "slider_value_off_grid",
        "slider_value_off_grid_int_step",
    ],
)
def test_validator_rejections(sensor_dict: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        AppConfig.model_validate({"broker": {}, "sensors": [sensor_dict]})


def test_slider_decimal_value_on_grid_accepted() -> None:
    cfg = AppConfig.model_validate(
        {"sensors": [slider(min=0, max=14.4, step=0.5, value=12.5)]}
    )
    assert cfg.sensors[0].value == 12.5
    assert cfg.sensors[0].step == 0.5


def test_interval_error_message_names_0_1() -> None:
    with pytest.raises(ValidationError) as excinfo:
        AppConfig.model_validate({"sensors": [slider(min=0, max=10, interval=0)]})
    assert "0.1" in str(excinfo.value)


def test_byte_boundaries_accepted() -> None:
    for value in (0, 255):
        cfg = AppConfig.model_validate(
            {"sensors": [{"type": "byte", "name": "b", "topic": "x", "value": value}]}
        )
        assert cfg.sensors[0].value == value


# ---------------------------------------------------------------------------
# template mode
# ---------------------------------------------------------------------------


def test_valid_template_accepted() -> None:
    cfg = AppConfig.model_validate(
        {
            "sensors": [
                slider(
                    payload_mode="template",
                    template='{"temp": {{value}}, "unit": "C"}',
                )
            ]
        }
    )
    assert cfg.sensors[0].template == '{"temp": {{value}}, "unit": "C"}'


# ---------------------------------------------------------------------------
# QA scenario: min > max names the constraint
# ---------------------------------------------------------------------------


def test_min_greater_than_max_raises_with_constraint_message(tmp_path) -> None:
    path = tmp_path / "bad.yaml"
    path.write_text(
        yaml.safe_dump({"sensors": [slider(min=10, max=5)]}),
        encoding="utf-8",
    )
    with pytest.raises(ValidationError) as excinfo:
        load_config(path)
    message = str(excinfo.value)
    assert "min" in message and "max" in message


# ---------------------------------------------------------------------------
# format_value
# ---------------------------------------------------------------------------


def test_format_value_required_example() -> None:
    assert format_value(3.3000000000000003, 0.1) == "3.3"


def test_format_value_cases() -> None:
    assert format_value(22.400000000000002, 0.1) == "22.4"
    assert format_value(3.0, 0.1) == "3"
    assert format_value(0.5, 0.25) == "0.5"
    assert format_value(22.45, 0.05) == "22.45"
    assert format_value(2.0, 1) == "2"
    assert format_value(-0.0, 0.1) == "0"
    assert format_value(100.0, 5) == "100"
