// Sensor Simulator — dashboard client (plan Todos 8-10).
//
// WebSocket client: snapshot-on-connect plus broadcast deltas. Card rendering
// lives in widgets.js (renderCard / updateCardValue / removeCard); this module
// owns the socket, the in-memory state and the event dispatch. Value changes —
// sensor_state echoes and value-only sensor_updated broadcasts — patch the
// live card in place; the grid is never re-rendered for a value change. Toasts
// (queue, kinds, auto-dismiss) live here; the config-form modals (Add/Edit
// Sensor, MQTT settings, Delete confirm) live in forms.js.
//
// Server -> client: snapshot, sensor_state, sensor_added, sensor_updated,
//   sensor_deleted, sensors_reordered, mqtt_status, publish_ack,
//   publish_failure, ping.
// Client -> server: { type: "set_value", sensor_id, value, request_id }.

import { renderCard, updateCardValue, removeCard, setSendValue } from "./widgets.js";
import { openAddSensor, openEditSensor, openMqttSettings, openDeleteConfirm, setToast } from "./forms.js";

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

const TOAST_LIMIT = 4;
const toastQueue = [];
const toastTimers = new Map();
const TOAST_KIND_CLASS = {
  error: "border-err/40 text-err",
  success: "border-ok/40 text-ok",
  info: "border-line text-ink",
};
let toastSeq = 0;

function showToast(message, kind = "info") {
  toastQueue.push({ id: ++toastSeq, message, kind });
  pumpToasts();
}

function pumpToasts() {
  while (toastQueue.length > 0 && TOASTS.childElementCount < TOAST_LIMIT) {
    const next = toastQueue.shift();
    const el = document.createElement("div");
    el.className =
      "pointer-events-auto cursor-pointer rounded-lg border bg-surface px-4 py-3 text-sm shadow-lg " +
      (TOAST_KIND_CLASS[next.kind] ?? TOAST_KIND_CLASS.info);
    el.setAttribute("role", next.kind === "error" ? "alert" : "status");
    el.textContent = next.message;
    el.title = "Dismiss";
    el.addEventListener("click", () => {
      clearTimeout(toastTimers.get(next.id));
      toastTimers.delete(next.id);
      el.remove();
      pumpToasts();
    });
    TOASTS.appendChild(el);
    toastTimers.set(
      next.id,
      setTimeout(() => {
        toastTimers.delete(next.id);
        el.remove();
        pumpToasts();
      }, 5000)
    );
  }
}

//: Send a set_value command over the socket; widgets call this via setSendValue.
function sendSetValue(sensorId, value) {
  if (!socket || socket.readyState !== WebSocket.OPEN) return;
  socket.send(
    JSON.stringify({
      type: "set_value",
      sensor_id: sensorId,
      value,
      request_id: crypto.randomUUID(),
    }),
  );
}
setSendValue(sendSetValue);
setToast(showToast);

function render() {
  const isEmpty = sensors.length === 0;
  EMPTY.classList.toggle("hidden", !isEmpty);
  GRID.classList.toggle("hidden", isEmpty);
  GRID.replaceChildren(...sensors.map(renderCard));
}

function upsert(sensor) {
  const i = sensors.findIndex((s) => s.id === sensor.id);
  if (i === -1) sensors.push(sensor);
  else sensors[i] = { ...sensors[i], ...sensor };
}

//: The server broadcasts sensor_updated on EVERY set_value (the store watcher
//: diffs persisted configs). A diff limited to `value` is a value delta — it
//: must patch the live card in place, not re-render the grid.
function onlyValueDiffers(prev, next) {
  const a = { ...prev, value: undefined };
  const b = { ...next, value: undefined };
  return JSON.stringify(a) === JSON.stringify(b);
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
      // The server echoes the FULL sensor after set_value; the {sensor_id,
      // value} delta form is handled identically. Either way the live card is
      // patched in place — never a grid re-render on a value change.
      const id = msg.sensor?.id ?? msg.sensor_id;
      const value = msg.sensor?.value ?? msg.value;
      if (msg.sensor) {
        upsert(msg.sensor);
      } else if (id && value !== undefined) {
        const i = sensors.findIndex((s) => s.id === id);
        if (i !== -1) sensors[i] = { ...sensors[i], value };
      }
      if (id && value !== undefined) updateCardValue(id, value);
      break;
    }
    case "sensor_added":
      if (msg.sensor) upsert(msg.sensor);
      render();
      break;
    case "sensor_updated":
      if (msg.sensor) {
        const i = sensors.findIndex((s) => s.id === msg.sensor.id);
        const onlyValue = i !== -1 && onlyValueDiffers(sensors[i], msg.sensor);
        upsert(msg.sensor);
        if (onlyValue) updateCardValue(msg.sensor.id, msg.sensor.value);
        else render();
      }
      break;
    case "sensor_deleted":
      sensors = sensors.filter((s) => s.id !== msg.sensor_id);
      removeCard(msg.sensor_id);
      if (sensors.length === 0) render(); // reveal the empty state
      break;
    case "sensors_reordered": {
      //: Another tab (or this one's own PUT echo) persisted a new order —
      //: re-sort the array to match and rebuild the grid.
      const ids = Array.isArray(msg.ids) ? msg.ids : [];
      sensors.sort((a, b) => ids.indexOf(a.id) - ids.indexOf(b.id));
      render();
      break;
    }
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

GRID.addEventListener("click", (event) => {
  const actionBtn = event.target.closest("[data-action]");
  const card = actionBtn?.closest("[data-sensor-id]");
  if (!actionBtn || !card) return;
  const sensor = sensors.find((s) => s.id === card.dataset.sensorId);
  if (!sensor) return;
  if (actionBtn.dataset.action === "edit") openEditSensor(sensor);
  else if (actionBtn.dataset.action === "delete") openDeleteConfirm(sensor);
});

//: Drag-to-reorder via manual pointer tracking (HTML5 DnD fights the
//: interactive widgets inside cards and behaves inconsistently across
//: engines). A press arms a drag; past DRAG_THRESHOLD px it engages and
//: live-reorders with insertBefore (render() is never called mid-drag);
//: the new order is persisted on mouseup. Interactive controls inside a
//: card keep their normal behavior.
const DRAG_THRESHOLD = 5;
let drag = null;

function cardFrom(element) {
  return element?.closest("[data-sensor-id]");
}

GRID.addEventListener("mousedown", (event) => {
  if (event.button !== 0) return;
  const card = cardFrom(event.target);
  if (!card) return;
  const handle = event.target.closest('[data-role="drag-handle"]');
  const interactive = event.target.closest("button, input, select, textarea, a");
  if (!handle && interactive) return;
  event.preventDefault();
  drag = {
    id: card.dataset.sensorId,
    startX: event.clientX,
    startY: event.clientY,
    active: false,
  };
});

document.addEventListener("mousemove", (event) => {
  if (!drag) return;
  if (!drag.active) {
    if (Math.hypot(event.clientX - drag.startX, event.clientY - drag.startY) < DRAG_THRESHOLD) {
      return;
    }
    drag.active = true;
    const card = GRID.querySelector('[data-sensor-id="' + CSS.escape(drag.id) + '"]');
    card?.classList.add("opacity-40", "border-accent-soft");
    document.body.classList.add("select-none", "cursor-grabbing");
  }
  const draggedCard = GRID.querySelector('[data-sensor-id="' + CSS.escape(drag.id) + '"]');
  const target = cardFrom(document.elementFromPoint(event.clientX, event.clientY));
  if (!target || !draggedCard || target === draggedCard) return;
  const rect = target.getBoundingClientRect();
  const before = event.clientY < rect.top + rect.height / 2;
  const at = before ? target : target.nextSibling;
  if (at === draggedCard || (before && target.previousSibling === draggedCard)) {
    return; // no-op: dragged card already in that slot
  }
  GRID.insertBefore(draggedCard, at);
});

document.addEventListener("mouseup", () => {
  if (!drag) return;
  const wasActive = drag.active;
  const draggedCard = GRID.querySelector('[data-sensor-id="' + CSS.escape(drag.id) + '"]');
  draggedCard?.classList.remove("opacity-40", "border-accent-soft");
  document.body.classList.remove("select-none", "cursor-grabbing");
  const movedId = drag.id;
  drag = null;
  if (!wasActive) return; // a plain click — nothing to persist
  const ids = [...GRID.querySelectorAll("[data-sensor-id]")]
    .map((card) => card.dataset.sensorId);
  fetch("/api/sensors/order", {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ ids }),
  })
    .then((res) => {
      if (!res.ok) throw new Error("HTTP " + res.status);
      sensors.sort((a, b) => ids.indexOf(a.id) - ids.indexOf(b.id));
      render();
      showToast("Sensor order saved", "success");
    })
    .catch(() => {
      showToast("Failed to save order", "error");
      render(); // restore the server order
    });
});

document.getElementById("add-sensor-btn")?.addEventListener("click", openAddSensor);
document.getElementById("mqtt-settings-btn")?.addEventListener("click", openMqttSettings);
document.getElementById("empty-state-add-btn")?.addEventListener("click", openAddSensor);
