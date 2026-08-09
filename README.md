# Sensor Simulator

A local MQTT traffic simulator with a dark dashboard. Configure sensors
(slider / switch / byte) through the web UI, and the app streams their values
to an MQTT broker at a fixed interval — ready for your downstream MQTT
consumers to observe. FastAPI + aiomqtt on the backend, a vanilla-JS +
Tailwind v4 (standalone) dashboard on the frontend, config in a single
pydantic-validated `config.yaml`.

## Architecture

`config.yaml` is loaded into a `ConfigStore`, the `SimulationEngine` starts one
publish task per enabled sensor that re-publishes the sensor's current value to
its MQTT topic every `interval` seconds; every config change is diffed and the
running tasks are reconciled (added/removed/recreated) without restarting the
app. All state flows over MQTT through the `MQTTManager` (QoS 0, non-retained),
while the in-process `Hub` broadcasts every event — sensor CRUD deltas, MQTT
status, publish failures — to all connected browsers over one WebSocket, so a
second tab stays in sync with zero reloads. The REST API (`/api/sensors`,
`/api/broker`, `/api/state`) is a thin facade over the store and the MQTT
manager — no business logic of its own — and the only writer of `config.yaml`.

## Prerequisites

- [uv](https://docs.astral.sh/uv/) — project manager / Python 3.11 environment
- [Docker](https://www.docker.com/) — runs the local dev MQTT broker
  (`eclipse-mosquitto:2`)
- Optional: `mosquitto` client tools (`mosquitto_sub` / `mosquitto_pub`) to
  observe live traffic — e.g. `brew install mosquitto`

## Setup (from a fresh clone)

```bash
uv sync                 # create the venv from uv.lock (Python 3.11)
scripts/setup.sh        # download the Tailwind v4 standalone binary into bin/
docker compose up -d    # start the local dev MQTT broker on 1883
```

`docker compose ps` should show the mosquitto service as `healthy` before you
run the app (first start takes a few seconds to pull the image).

## Run

```bash
scripts/run.sh          # builds web/static/app.css, then serves the app
```

Open <http://localhost:8000>. The dashboard starts with an empty state — click
**Add sensor** to create your first slider/switch/byte sensor.

## Remote access

`scripts/run.sh` binds uvicorn to `0.0.0.0`, so the dashboard is reachable from
any machine on your network at

```
http://<this-machine-ip>:8000
```

Find your machine's IP with `ipconfig getifaddr en0` (macOS) or
`hostname -I` (Linux). Port override: `PORT=9000 scripts/run.sh`.

## Using a real MQTT broker

The docker mosquitto on `localhost:1883` is only the local development default.
To target a real broker — any host/port, with or without username/password/TLS
— open the **MQTT settings** modal in the dashboard and save the new values, or
edit `config.yaml` directly:

```yaml
broker:
  host: broker.example.com
  port: 8883
  username: your-user
  password: your-pass
  tls: true
  ca_cert: /path/to/ca.pem   # optional
```

No code changes needed — the app reconnects on the next tick. (UI edits also
persist to `config.yaml`, so both entry points stay in sync.)

## Verify live publishes

With the app running and at least one sensor enabled, subscribe to its topic
from any MQTT client:

```bash
mosquitto_sub -h <broker-host> -t 'your/topic' -v
```

With the local dev broker that is `mosquitto_sub -h localhost -t 'your/topic' -v`.
Each received line shows the topic and the sensor's current value (e.g.
`your/topic 42`), once immediately on sensor start and then every `interval`
seconds. A handy snapshot: `curl localhost:8000/api/state`.

## Tests

```bash
uv run pytest                            # unit suite (fast, no broker needed)
uv run pytest -m integration             # broker integration tests
SENSOR_SIM_TEST_BROKER=host:port uv run pytest -m integration
```

Integration tests run against the broker at `SENSOR_SIM_TEST_BROKER` (default
`localhost:1883` — the docker mosquitto). With the broker reachable they pass;
without one they **skip** with a clear message rather than fail, so the unit
suite stays green on a machine with no broker at all. The restart test needs
the compose container `sim-mosq` (the default compose project) to stop/start
the broker for the reconnect scenario.

## Project layout

```
app/                 FastAPI app: config, store, engine, mqtt, hub, ws, api, main
web/                 dashboard (index.html, Tailwind input.css, js/)
scripts/             setup.sh (Tailwind binary), build_css.sh, run.sh
mosquitto/           local dev broker config (mounted by docker compose)
config.yaml          committed defaults; runtime edits are expected
docker-compose.yml   local dev MQTT broker (eclipse-mosquitto:2)
```
