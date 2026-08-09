// Sensor Simulator — per-type sensor widgets (plan Todo 9).
// renderCard() builds a sensor card per type; updateCardValue() patches a live
// card in place on sensor_state (never re-rendering the grid); removeCard()
// drops a card on sensor_deleted. Colors use the @theme tokens in web/input.css
// only. Todo 10 hooks: data-sensor-id/-type on cards, data-action on buttons,
// data-role on every interactive widget.

const TYPE_LABEL = { slider: "Slider", switch: "Switch", byte: "Byte" };

//: 6-dot grip icon (2 columns x 3 rows) for the drag-reorder handle. Inline
//: SVG so no external icon library is needed; fill follows currentColor.
const GRIP_SVG =
  '<svg viewBox="0 0 16 16" width="14" height="14" fill="currentColor" ' +
  'aria-hidden="true"><circle cx="5" cy="3" r="1.2"></circle>' +
  '<circle cx="11" cy="3" r="1.2"></circle>' +
  '<circle cx="5" cy="8" r="1.2"></circle>' +
  '<circle cx="11" cy="8" r="1.2"></circle>' +
  '<circle cx="5" cy="13" r="1.2"></circle>' +
  '<circle cx="11" cy="13" r="1.2"></circle></svg>';

const STAMP_EMPTY = "not published yet";

//: WS sender registered by app.js (which owns the socket).
let sendValue = () => {};

export function setSendValue(fn) {
  sendValue = fn;
}

//: Trailing-edge debounce timers per sensor id (slider throttle >= 50ms).
const debounce = new Map();

function escapeHtml(value) {
  return String(value).replace(/[&<>"']/g, (ch) => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    '"': "&quot;",
    "'": "&#39;",
  })[ch]);
}

function byId(sensorId) {
  return document.querySelector(`[data-sensor-id="${CSS.escape(sensorId)}"]`);
}

function formatSlider(value, step) {
  const stepDecimals = String(step).split(".")[1]?.length ?? 0;
  const valueDecimals = (String(value).split(".")[1] || "").length;
  const decimals = Math.max(stepDecimals, valueDecimals);
  return Number(value).toFixed(decimals).replace(/\.?0+$/, "");
}

function toBinary(value) {
  return (Number(value) & 0xff).toString(2).padStart(8, "0");
}

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function timeStamp(date = new Date()) {
  return date.toLocaleTimeString([], { hour12: false });
}

//: Shared accessible switch — <button role="switch"> with a sliding thumb;
//: used for both the enabled toggle and the switch sensor widget.
function toggleMarkup(role, checked, label) {
  return (
    '<button type="button" role="switch" data-role="' + role + '" aria-checked="' +
    checked + '" aria-label="' + escapeHtml(label) + '" class="flex h-5 w-9 shrink-0 ' +
    'cursor-pointer items-center rounded-full px-0.5 transition-colors ' +
    'focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-accent/60 ' +
    (checked ? "bg-ok/70" : "bg-surface-2") + '"><span class="h-4 w-4 rounded-full ' +
    'transition-transform ' + (checked ? "translate-x-4 bg-bg" : "translate-x-0 bg-faint") +
    '"></span></button>'
  );
}

function setChecked(toggle, checked) {
  toggle.setAttribute("aria-checked", String(checked));
  toggle.classList.toggle("bg-ok/70", checked);
  toggle.classList.toggle("bg-surface-2", !checked);
  const thumb = toggle.querySelector("span");
  thumb.classList.toggle("translate-x-4", checked);
  thumb.classList.toggle("bg-bg", checked);
  thumb.classList.toggle("bg-faint", !checked);
}

//: Static placeholder in the widget area when a sensor is disabled.
function disabledNote(label) {
  return (
    '<div class="mt-3 rounded-lg border border-line bg-surface-2/50 px-3 py-2 ' +
    'text-xs text-muted">' + label + ' disabled</div>'
  );
}

function sliderHtml(sensor, enabled) {
  const min = Number(sensor.min);
  const max = Number(sensor.max);
  const step = sensor.step ?? 1;
  if (!enabled) return disabledNote("Slider");
  const vertical = sensor.orientation === "vertical";
  const range =
    '<input type="range" data-role="slider" min="' + min +
    '" max="' + max + '" step="' + step + '" value="' + (sensor.value ?? min) +
    '" aria-label="' + escapeHtml(sensor.name) + ' value" class="' +
    (vertical ? "slider-vertical accent-accent" : "w-full cursor-pointer accent-accent") +
    '" />';
  if (vertical) {
    return (
      '<div class="mt-4"><div class="flex flex-col items-center gap-2">' +
      '<span class="text-[10px] tabular-nums text-faint">' + max + '</span>' +
      '<div class="flex h-40 w-8 items-center justify-center">' + range + '</div>' +
      '<span class="text-[10px] tabular-nums text-faint">' + min + '</span>' +
      '</div></div>'
    );
  }
  return (
    '<div class="mt-4">' + range + '<div class="mt-1 flex ' +
    'justify-between text-[10px] tabular-nums text-faint"><span>' + min +
    '</span><span>' + max + '</span></div></div>'
  );
}

function switchHtml(sensor, enabled) {
  const on = sensor.on_payload ?? "1";
  const off = sensor.off_payload ?? "0";
  const checked = String(sensor.value ?? on) === String(on);
  if (!enabled) return disabledNote("Switch");
  return (
    '<div class="mt-4 flex items-center justify-center gap-3">' +
    toggleMarkup("switch-widget", checked, "Toggle " + sensor.name + " switch") +
    '<span data-role="switch-label" class="font-mono text-xs text-muted">' +
    (checked ? escapeHtml(on) : escapeHtml(off)) + '</span></div>'
  );
}

//: 8 bit chips MSB-first (leftmost = bit 7); clicks XOR via dataset.value.
//: Labels (from the container's persisted dataset.labels, MSB-first) render
//: under each chip; empty labels render &nbsp; so all 8 columns stay aligned.
function renderChips(container, value) {
  const n = Number(value) & 0xff;
  container.dataset.value = String(n);
  let labels = [];
  try { labels = JSON.parse(container.dataset.labels || "[]"); } catch { labels = []; }
  if (!Array.isArray(labels)) labels = [];
  container.innerHTML = Array.from({ length: 8 }, (_, i) => {
    const bit = 7 - i;
    const on = (n >> bit) & 1;
    const label = labels[i] != null ? String(labels[i]) : "";
    return (
      '<span class="flex flex-col items-center gap-1">' +
      '<button type="button" data-bit="' + bit + '" aria-label="bit ' + bit +
      '" title="bit ' + bit + ' = ' + 2 ** bit + '" class="h-8 w-7 shrink-0 rounded ' +
      'font-mono text-xs font-semibold transition-colors focus-visible:outline-none ' +
      'focus-visible:ring-2 focus-visible:ring-accent/60 ' +
      (on ? "bg-accent text-bg" : "bg-surface-2 text-muted hover:bg-line") + '">' +
      (on ? "1" : "0") + '</button>' +
      '<span class="max-w-8 truncate text-[9px] leading-tight text-muted" title="' +
      escapeHtml(label) + '">' + (label ? escapeHtml(label) : "&nbsp;") + '</span>' +
      '</span>'
    );
  }).join("");
}

function byteHtml(sensor, enabled) {
  const value = Number(sensor.value ?? 0) & 0xff;
  if (!enabled) return disabledNote("Byte");
  return (
    '<div class="mt-4"><div data-role="bits" data-value="' + value +
    '" aria-label="8-bit value" class="flex cursor-pointer items-center ' +
    'justify-between gap-1"></div><p data-role="byte-binary" class="mt-2 ' +
    'text-center font-mono text-sm tracking-widest text-ink">' +
    toBinary(value) + '</p></div>'
  );
}

export function renderCard(sensor) {
  const enabled = sensor.enabled !== false;
  const name = escapeHtml(sensor.name);
  const topic = escapeHtml(sensor.topic);
  const type = escapeHtml(sensor.type);
  const interval = Number(sensor.interval ?? 1);
  const unit = sensor.unit ? '<span class="text-sm font-normal text-muted">' +
    escapeHtml(sensor.unit) + "</span>" : "";

  const card = document.createElement("article");
  card.className =
    "rounded-card flex flex-col border border-line bg-surface p-4 " +
    (enabled ? "" : "opacity-60");
  card.dataset.sensorId = sensor.id;
  card.dataset.sensorType = sensor.type;
  if (sensor.type === "slider") {
    card.dataset.step = String(sensor.step ?? 1);
    card.dataset.unit = sensor.unit ?? "";
  } else if (sensor.type === "switch") {
    card.dataset.onPayload = sensor.on_payload ?? "1";
    card.dataset.offPayload = sensor.off_payload ?? "0";
  }

  const widget =
    sensor.type === "slider" ? sliderHtml(sensor, enabled)
    : sensor.type === "switch" ? switchHtml(sensor, enabled)
    : byteHtml(sensor, enabled);

  card.innerHTML =
    '<header class="flex items-start justify-between gap-2"><div class="min-w-0">' +
    '<div class="flex items-center gap-2"><h3 class="truncate text-sm font-semibold ' +
    'text-ink">' + name + '</h3><span class="shrink-0 rounded bg-surface-2 px-1.5 ' +
    'py-0.5 text-[10px] uppercase tracking-wide text-muted">' +
    (TYPE_LABEL[sensor.type] ?? type) + '</span></div>' +
    '<p class="mt-1 truncate font-mono text-xs text-faint">' + topic + '</p></div>' +
    '<div class="flex shrink-0 items-center gap-1">' +
    '<button type="button" data-role="drag-handle" ' +
    'aria-label="Drag to reorder ' + name + '" title="Drag to reorder" ' +
    'class="cursor-grab rounded px-1 py-1 text-muted transition-colors ' +
    'hover:text-ink focus-visible:outline-none focus-visible:ring-2 ' +
    'focus-visible:ring-accent/60">' + GRIP_SVG + '</button>' +
    '<button type="button" data-action="edit" aria-label="Edit ' + name +
    '" title="Edit (wired in Todo 10)" class="rounded border border-line px-2 py-1 ' +
    'text-xs text-muted transition-colors hover:border-accent-soft hover:text-ink">' +
    'Edit</button>' +
    '<button type="button" data-action="delete" aria-label="Delete ' + name +
    '" title="Delete (wired in Todo 10)" class="rounded border border-line px-2 py-1 ' +
    'text-xs text-muted transition-colors hover:border-err/40 hover:text-err">' +
    'Delete</button></div></header>' +
    '<div class="mt-3 flex items-baseline justify-between gap-2">' +
    '<div class="flex items-baseline gap-1"><output data-role="value" ' +
    'class="text-2xl font-semibold text-ink">' + escapeHtml(sensor.value ?? "—") +
    '</output>' + unit + '</div>' +
    '<span data-role="stamp" class="text-[10px] tabular-nums text-faint">' +
    STAMP_EMPTY + '</span></div>' +
    widget +
    '<footer class="mt-3 flex items-center justify-between border-t border-line pt-3">' +
    '<div class="flex items-center gap-2 text-xs text-muted"><span>Enabled</span>' +
    toggleMarkup("enabled-toggle", enabled, "Toggle " + sensor.name + " enabled") +
    '</div><span class="text-xs tabular-nums text-faint">every ' + interval + 's</span>' +
    '</footer>';

  const bits = card.querySelector('[data-role="bits"]');
  if (bits) {
    //: Persist bit labels on the container so state-echo re-renders keep them.
    bits.dataset.labels = JSON.stringify(sensor.bit_labels ?? []);
    renderChips(bits, sensor.value ?? 0);
  }
  wire(card, sensor);
  return card;
}

function wire(card, sensor) {
  // Enabled toggle → PUT /api/sensors/{id} {"enabled": bool}; reverted on error.
  const toggle = card.querySelector('[data-role="enabled-toggle"]');
  if (toggle) {
    toggle.addEventListener("click", () => {
      const next = toggle.getAttribute("aria-checked") !== "true";
      setChecked(toggle, next);
      fetch("/api/sensors/" + encodeURIComponent(sensor.id), {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ enabled: next }),
      }).catch(() => setChecked(toggle, !next));
    });
  }

  // Slider: live readout while moving + trailing-edge debounced set_value.
  const slider = card.querySelector('[data-role="slider"]');
  if (slider) {
    const step = Number(card.dataset.step || "1");
    slider.addEventListener("input", () => {
      const v = parseFloat(slider.value);
      const readout = card.querySelector('[data-role="value"]');
      if (readout) readout.textContent = formatSlider(v, step);
      clearTimeout(debounce.get(sensor.id));
      debounce.set(sensor.id, setTimeout(() => sendValue(sensor.id, v), 50));
    });
  }

  // Switch: send the payload STRING matching the new state, update the UI.
  const sw = card.querySelector('[data-role="switch-widget"]');
  if (sw) {
    sw.addEventListener("click", () => {
      const checked = sw.getAttribute("aria-checked") !== "true";
      setChecked(sw, checked);
      const payload = checked ? card.dataset.onPayload : card.dataset.offPayload;
      const label = card.querySelector('[data-role="switch-label"]');
      if (label) label.textContent = payload;
      const readout = card.querySelector('[data-role="value"]');
      if (readout) readout.textContent = payload;
      sendValue(sensor.id, payload);
    });
  }

  // Byte: bit chips toggle via delegation (survives renderChips innerHTML).
  const bits = card.querySelector('[data-role="bits"]');
  if (bits) {
    bits.addEventListener("click", (event) => {
      const chip = event.target.closest("[data-bit]");
      if (!chip) return;
      const next = Number(bits.dataset.value || "0") ^ (1 << Number(chip.dataset.bit));
      renderChips(bits, next);
      const readout = card.querySelector('[data-role="value"]');
      if (readout) readout.textContent = String(next);
      sendValue(sensor.id, next);
    });
  }
}

//: Patch a live card's value readout + widget state in place (no re-render);
//: stamps the client-side local time when a sensor_state arrives.
export function updateCardValue(sensorId, value, timestamp = new Date()) {
  const card = byId(sensorId);
  if (!card) return;
  const stamp = card.querySelector('[data-role="stamp"]');
  if (stamp) stamp.textContent = "updated " + timeStamp(timestamp);
  const readout = card.querySelector('[data-role="value"]');
  if (card.dataset.sensorType === "slider") {
    const step = Number(card.dataset.step || "1");
    if (readout) readout.textContent = formatSlider(value, step);
    const slider = card.querySelector('[data-role="slider"]');
    if (slider) {
      slider.value = String(clamp(Number(value), Number(slider.min), Number(slider.max)));
    }
  } else if (card.dataset.sensorType === "switch") {
    const checked = String(value) === String(card.dataset.onPayload);
    const sw = card.querySelector('[data-role="switch-widget"]');
    if (sw) setChecked(sw, checked);
    const label = card.querySelector('[data-role="switch-label"]');
    if (label) label.textContent = String(value);
    if (readout) readout.textContent = String(value);
  } else if (card.dataset.sensorType === "byte") {
    const n = Number(value) & 0xff;
    if (readout) readout.textContent = String(n);
    const binary = card.querySelector('[data-role="byte-binary"]');
    if (binary) binary.textContent = toBinary(n);
    const bits = card.querySelector('[data-role="bits"]');
    if (bits) renderChips(bits, n);
  }
}

export function removeCard(sensorId) {
  clearTimeout(debounce.get(sensorId));
  debounce.delete(sensorId);
  byId(sensorId)?.remove();
}
