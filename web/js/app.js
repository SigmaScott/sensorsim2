// Sensor Simulator — frontend scaffold (plan Todo 8).
//
// WebSocket client: snapshot-on-connect plus broadcast deltas. No REST fetch,
// no polling — the server pushes everything. The card renderer is a minimal
// placeholder (Todo 9 builds real sensor widgets) and the toast + forms are
// stubbed (Todo 10 fills them out).
//
// Server -> client: snapshot, sensor_state, sensor_added, sensor_updated,
//   sensor_deleted, mqtt_status, publish_ack, publish_failure.
// Client -> server: { type: "set_value", sensor_id, value, request_id }.

const PILL = document.getElementById("mqtt-status");
const GRID = document.getElementById("sensor-grid");
const EMPTY = document.getElementById("empty-state");
const TOASTS = document.getElementById("toast-container");

const STATUS_LABEL = {
  connected: "Connected",
  reconnecting: "Reconnecting",
  disconnected: "Disconnected",
};

let sensors = [];
let socket = null;
let reconnectDelay = 1000; // starts at 1s, doubles per failed attempt
let reconnectTimer = null;
let closed = false;

function escapeHtml(value) {
  return String(value).replace(/[&<>"']/g, (ch) => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    '"': "&quot;",
    "'": "&#39;",
  })[ch]);
}

function setPill(status) {
  const label = STATUS_LABEL[status] ?? STATUS_LABEL.disconnected;
  PILL.textContent = label;
  PILL.className =
    "rounded-full px-3 py-1 text-xs font-medium " +
    (status === "connected"
      ? "bg-ok/10 text-ok"
      : status === "reconnecting"
        ? "bg-warn/10 text-warn"
        : "bg-surface-2 text-muted");
}

// Minimal toast; Todo 10 fills this out (queues, kinds, timers).
function showToast(message, kind = "error") {
  const el = document.createElement("div");
  el.className =
    "pointer-events-auto rounded-lg border bg-surface px-4 py-3 text-sm " +
    (kind === "error"
      ? "border-err/40 text-err"
      : kind === "success"
        ? "border-ok/40 text-ok"
        : "border-line text-ink");
  el.textContent = message;
  TOASTS.appendChild(el);
  setTimeout(() => el.remove(), 5000);
}

// Placeholder card renderer — Todo 9 replaces this with real widgets.
function cardHtml(sensor) {
  const value = sensor.value ?? "—";
  const unit = sensor.unit
    ? ` <span class="text-sm font-normal text-muted">${escapeHtml(sensor.unit)}</span>`
    : "";
  return `
    <div class="rounded-card border border-line bg-surface p-4" data-sensor-id="${escapeHtml(sensor.id)}">
      <div class="flex items-center justify-between gap-2">
        <span class="truncate text-sm font-medium">${escapeHtml(sensor.name)}</span>
        <span class="shrink-0 rounded bg-surface-2 px-1.5 py-0.5 text-[10px] uppercase tracking-wide text-muted">${escapeHtml(sensor.type)}</span>
      </div>
      <div class="mt-3 text-2xl font-semibold text-ink">${escapeHtml(value)}${unit}</div>
      <div class="mt-1 truncate text-xs text-faint">${escapeHtml(sensor.topic)}</div>
    </div>`;
}

function render() {
  const isEmpty = sensors.length === 0;
  EMPTY.classList.toggle("hidden", !isEmpty);
  GRID.classList.toggle("hidden", isEmpty);
  GRID.innerHTML = sensors.map(cardHtml).join("");
}

function upsert(sensor) {
  const i = sensors.findIndex((s) => s.id === sensor.id);
  if (i === -1) sensors.push(sensor);
  else sensors[i] = { ...sensors[i], ...sensor };
}

function handleMessage(msg) {
  switch (msg?.type) {
    case "ping":
      break; // hub heartbeat — nothing to render
    case "snapshot":
      sensors = Array.isArray(msg.sensors) ? [...msg.sensors] : [];
      if (msg.mqtt_status) setPill(msg.mqtt_status);
      render();
      break;
    case "sensor_state": {
      // Full sensor object (set_value path) or {sensor_id, value} delta.
      if (msg.sensor) {
        upsert(msg.sensor);
      } else if (msg.sensor_id && msg.value !== undefined) {
        const i = sensors.findIndex((s) => s.id === msg.sensor_id);
        if (i !== -1) sensors[i] = { ...sensors[i], value: msg.value };
      }
      render();
      break;
    }
    case "sensor_added":
    case "sensor_updated":
      if (msg.sensor) upsert(msg.sensor);
      render();
      break;
    case "sensor_deleted":
      sensors = sensors.filter((s) => s.id !== msg.sensor_id);
      render();
      break;
    case "mqtt_status":
      setPill(msg.status);
      break;
    case "publish_ack":
      showToast("Value published", "success");
      break;
    case "publish_failure":
      showToast(msg.error ?? "Publish failed — MQTT not connected", "error");
      break;
    default:
      console.warn("sensor-sim: unknown message type", msg?.type);
  }
}

function connect() {
  if (closed) return;
  clearTimeout(reconnectTimer);
  const proto = location.protocol === "https:" ? "wss" : "ws";
  socket = new WebSocket(`${proto}://${location.host}/ws`);

  socket.addEventListener("open", () => {
    reconnectDelay = 1000; // reset backoff once connected
  });

  socket.addEventListener("message", (event) => {
    try {
      handleMessage(JSON.parse(event.data));
    } catch (err) {
      console.warn("sensor-sim: bad frame", err);
    }
  });

  socket.addEventListener("close", () => {
    if (closed) return;
    socket = null;
    setPill("disconnected");
    reconnectTimer = setTimeout(connect, reconnectDelay);
    reconnectDelay = Math.min(reconnectDelay * 2, 30000);
  });

  socket.addEventListener("error", () => {
    socket?.close();
  });
}

connect();
