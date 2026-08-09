// Sensor Simulator — config forms (plan Todo 10).
// Accessible overlay modal system (role=dialog + aria-modal, focus trap,
// Escape/backdrop close, focus restore) for Add/Edit Sensor, MQTT settings
// and Delete confirm. Mutations go through the REST API only; cards appear /
// update / disappear via the WS broadcasts handled by app.js — no client-side
// state, no grid mutation. Toasts come from app.js via setToast() (no cycle).

const API = "/api";
const INPUT_CLS = "w-full rounded-lg border border-line bg-surface-2 px-3 py-2 text-sm text-ink placeholder:text-faint focus:outline-none focus-visible:ring-2 focus-visible:ring-accent/60";
const BTN_GHOST = "rounded-lg border border-line bg-surface px-4 py-2 text-sm text-muted transition-colors hover:border-accent-soft hover:text-ink focus:outline-none focus-visible:ring-2 focus-visible:ring-accent/60";
const BTN_PRIMARY = "rounded-lg bg-accent px-4 py-2 text-sm font-medium text-bg transition-opacity hover:opacity-90 disabled:cursor-not-allowed disabled:opacity-50 focus:outline-none focus-visible:ring-2 focus-visible:ring-accent/60";
const BTN_DANGER = "rounded-lg border border-err/40 bg-err/10 px-4 py-2 text-sm font-medium text-err transition-colors hover:bg-err/20 disabled:cursor-not-allowed disabled:opacity-50 focus:outline-none focus-visible:ring-2 focus-visible:ring-err/60";
const CLOSE_SVG = '<svg viewBox="0 0 16 16" class="h-4 w-4" aria-hidden="true"><path d="M4 4l8 8M12 4l-8 8" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round"/></svg>';
const FOCUSABLE = 'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';
const TYPE_OPTIONS = ["slider", "switch", "byte"];

let toast = () => {};
export function setToast(fn) { toast = fn; }

let overlay = null;
let lastFocused = null;
let modalSeq = 0;

function ensureModalRoot() {
  let root = document.getElementById("modal-root");
  if (!root) { root = document.createElement("div"); root.id = "modal-root"; document.body.appendChild(root); }
  return root;
}

function finishClose() {
  document.body.classList.remove("overflow-hidden");
  if (lastFocused && typeof lastFocused.focus === "function") lastFocused.focus();
  lastFocused = null;
}

function trapFocus(panel, event) {
  const focusables = Array.from(panel.querySelectorAll(FOCUSABLE)).filter((el) => el.offsetParent !== null);
  if (!focusables.length) return;
  const first = focusables[0];
  const last = focusables[focusables.length - 1];
  if (event.shiftKey && document.activeElement === first) { event.preventDefault(); last.focus(); }
  else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); first.focus(); }
}

function closeOverlay(instant = false) {
  if (!overlay) return;
  const ov = overlay;
  overlay = null;
  if (instant) { ov.remove(); finishClose(); return; }
  const panel = ov.querySelector('[role="dialog"]');
  if (panel) panel.classList.add("opacity-0", "scale-95");
  ov.classList.add("opacity-0");
  setTimeout(() => ov.remove(), 150);
  finishClose();
}

function openOverlay(panelHtml, onMount) {
  closeOverlay(true);
  lastFocused = document.activeElement;
  const root = ensureModalRoot();
  const ov = document.createElement("div");
  ov.className = "fixed inset-0 z-50 overflow-y-auto bg-bg/80 backdrop-blur-sm opacity-0 transition-opacity duration-150";
  const wrap = document.createElement("div");
  wrap.className = "flex min-h-full items-center justify-center p-4";
  const panel = document.createElement("div");
  panel.setAttribute("role", "dialog");
  panel.setAttribute("aria-modal", "true");
  panel.className = "w-full max-w-md scale-95 opacity-0 transition duration-150 ease-out";
  panel.innerHTML = panelHtml;
  const heading = panel.querySelector("h2");
  if (heading && heading.id) panel.setAttribute("aria-labelledby", heading.id);
  panel.querySelectorAll("[data-field]").forEach((el) => {
    if (!el.hasAttribute("aria-describedby")) el.setAttribute("aria-describedby", (el.id || el.dataset.field) + "-error");
  });
  wrap.appendChild(panel);
  ov.appendChild(wrap);
  root.appendChild(ov);
  overlay = ov;
  requestAnimationFrame(() => requestAnimationFrame(() => {
    ov.classList.remove("opacity-0");
    panel.classList.remove("opacity-0", "scale-95");
  }));
  ov.addEventListener("click", (event) => {
    const actionBtn = event.target.closest("[data-action]");
    if (actionBtn && (actionBtn.dataset.action === "cancel" || actionBtn.dataset.action === "close")) { closeOverlay(); return; }
    if (event.target === ov || event.target === wrap) closeOverlay();
  });
  ov.addEventListener("keydown", (event) => {
    if (event.key === "Escape") { event.preventDefault(); closeOverlay(); }
    else if (event.key === "Tab") trapFocus(panel, event);
  });
  document.body.classList.add("overflow-hidden");
  (panel.querySelector("[data-autofocus]") || panel.querySelector(FOCUSABLE) || panel).focus();
  if (onMount) onMount(panel);
  return panel;
}

function escapeHtml(value) {
  return String(value).replace(/[&<>"']/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[ch]);
}

function field(label, id, control) {
  return `<div><label for="${id}" class="mb-1.5 block text-xs font-medium text-muted">${label}</label>${control}<p id="${id}-error" data-error="${id}" class="mt-1 text-xs text-err" hidden></p></div>`;
}

function setFieldError(form, fieldName, message) {
  const input = form.querySelector(`[data-field="${fieldName}"]`);
  const err = form.querySelector(`[data-error="${fieldName}"]`);
  if (input) {
    if (message) input.setAttribute("aria-invalid", "true");
    else input.removeAttribute("aria-invalid");
    input.classList.toggle("border-err/70", Boolean(message));
  }
  if (err) { err.textContent = message || ""; err.hidden = !message; }
}

async function apiErrorText(res) {
  try {
    const data = await res.json();
    return typeof data.detail === "string" ? data.detail : JSON.stringify(data);
  } catch { return res.text(); }
}

function pydanticBrief(text) {
  for (const line of String(text).split("\n")) {
    const i = line.indexOf("[type=");
    if (i !== -1) return line.slice(0, i).trim();
  }
  const clean = String(text).trim();
  return clean.length > 140 ? clean.slice(0, 140) + "…" : clean;
}

function headerRow(title, titleId) {
  return `<div class="flex items-center justify-between border-b border-line px-5 py-4"><h2 id="${titleId}" class="text-base font-semibold text-ink">${title}</h2><button type="button" data-action="close" aria-label="Close dialog" class="rounded p-1 text-faint transition-colors hover:bg-surface-2 hover:text-ink focus:outline-none focus-visible:ring-2 focus-visible:ring-accent/60">${CLOSE_SVG}</button></div>`;
}

function typeSelect(current) {
  return `<select id="type" name="type" data-field="type" class="${INPUT_CLS}">${TYPE_OPTIONS.map((t) => `<option value="${t}"${t === current ? " selected" : ""}>${t[0].toUpperCase()}${t.slice(1)}</option>`).join("")}</select>`;
}

function typeFieldsHtml(type, v) {
  if (type === "slider") {
    const orientation = v.orientation ?? "horizontal";
    return `<div class="grid grid-cols-2 gap-3">${field("Min", "min", `<input id="min" name="min" type="number" step="any" data-field="min" value="${v.min ?? 0}" class="${INPUT_CLS}" />`)}${field("Max", "max", `<input id="max" name="max" type="number" step="any" data-field="max" value="${v.max ?? 100}" class="${INPUT_CLS}" />`)}${field("Step", "step", `<input id="step" name="step" type="number" step="any" data-field="step" value="${v.step ?? 1}" class="${INPUT_CLS}" />`)}${field("Unit", "unit", `<input id="unit" name="unit" type="text" data-field="unit" value="${escapeHtml(v.unit ?? "")}" placeholder="e.g. °C" class="${INPUT_CLS}" />`)}</div>` +
      field("Orientation", "orientation", `<select id="orientation" name="orientation" data-field="orientation" class="${INPUT_CLS}"><option value="horizontal"${orientation === "horizontal" ? " selected" : ""}>Horizontal</option><option value="vertical"${orientation === "vertical" ? " selected" : ""}>Vertical</option></select>`);
  }
  if (type === "switch") {
    return `<div class="grid grid-cols-2 gap-3">${field("On payload", "on-payload", `<input id="on-payload" name="on-payload" type="text" data-field="on-payload" value="${escapeHtml(v["on-payload"] ?? "1")}" class="${INPUT_CLS}" />`)}${field("Off payload", "off-payload", `<input id="off-payload" name="off-payload" type="text" data-field="off-payload" value="${escapeHtml(v["off-payload"] ?? "0")}" class="${INPUT_CLS}" />`)}</div>`;
  }
  if (type === "byte") {
    const labels = v.bit_labels ?? [];
    const bits = Array.from({ length: 8 }, (_, i) => {
      const bit = 7 - i;
      return field("Bit " + bit, "bit-label-" + bit,
        `<input id="bit-label-${bit}" name="bit-label-${bit}" type="text" data-field="bit-label-${bit}" value="${escapeHtml(labels[i] ?? "")}" class="${INPUT_CLS}" />`);
    }).join("");
    return `<div class="grid grid-cols-2 gap-3">${bits}</div>` +
      `<p class="rounded-lg border border-line bg-surface-2/50 px-3 py-2 text-xs text-faint">Byte sensors publish the decimal value (0–255) of the 8 bits; the labels are display-only and never appear in the payload.</p>`;
  }
  return "";
}

function sensorModalHtml(mode, sensor) {
  modalSeq += 1;
  const s = sensor ?? {};
  const isEdit = mode === "edit";
  const type = s.type ?? "slider";
  const modeValue = s.payload_mode ?? "number";
  return headerRow(isEdit ? "Edit sensor" : "Add sensor", "sensor-title-" + modalSeq) +
    `<form class="space-y-4 px-5 py-4" novalidate>
      ${field("Name", "name", `<input id="name" name="name" type="text" data-field="name" data-autofocus value="${escapeHtml(s.name ?? "")}" placeholder="e.g. Room temperature" class="${INPUT_CLS}" />`)}
      ${field("Type", "type", typeSelect(type))}
      ${field("Topic", "topic", `<input id="topic" name="topic" type="text" data-field="topic" value="${escapeHtml(s.topic ?? "")}" placeholder="e.g. sensors/room/temp" class="${INPUT_CLS}" />`)}
      ${field("Interval (s)", "interval", `<input id="interval" name="interval" type="number" step="0.1" min="0.1" data-field="interval" value="${s.interval ?? 1}" class="${INPUT_CLS}" />`)}
      <div><span class="mb-1.5 block text-xs font-medium text-muted">Payload mode</span>
        <div class="flex items-center gap-4">
          <label class="flex items-center gap-2 text-sm text-ink"><input type="radio" name="payload-mode" value="number" data-field="payload-mode" class="h-4 w-4 accent-accent"${modeValue === "number" ? " checked" : ""} /> Number</label>
          <label class="flex items-center gap-2 text-sm text-ink"><input type="radio" name="payload-mode" value="template" data-field="payload-mode" class="h-4 w-4 accent-accent"${modeValue === "template" ? " checked" : ""} /> Template</label>
        </div></div>
      <div id="template-wrap" class="${modeValue === "template" ? "" : "hidden"}">
        ${field("Template", "template", `<textarea id="template" name="template" data-field="template" rows="3" placeholder='e.g. {"temp": {{value}}}' class="${INPUT_CLS} font-mono"></textarea>`)}
        <p class="mt-1 text-xs text-faint">Format string — {{value}} is replaced by the sensor value.</p>
      </div>
      <label class="flex items-center gap-2 text-sm text-ink"><input type="checkbox" name="enabled" data-field="enabled" class="h-4 w-4 rounded accent-accent"${s.enabled !== false ? " checked" : ""} /> Enabled</label>
      <div data-role="type-fields" class="space-y-3">${typeFieldsHtml(type, s)}</div>
      <div class="flex justify-end gap-2 border-t border-line pt-4">
        <button type="button" data-action="cancel" class="${BTN_GHOST}">Cancel</button>
        <button type="submit" data-testid="submit-sensor" class="${BTN_PRIMARY}">${isEdit ? "Save changes" : "Add sensor"}</button>
      </div></form>`;
}

function validateSensor(form) {
  const errors = {};
  const val = (name) => form.elements[name].value.trim();
  if (!val("name")) errors.name = "Name is required";
  const topic = val("topic");
  if (!topic) errors.topic = "Topic is required";
  else if (/[+#]/.test(topic)) errors.topic = "MQTT wildcards + and # are not allowed";
  const intervalRaw = form.elements["interval"].value.trim();
  if (!intervalRaw) errors.interval = "Interval is required";
  else {
    const interval = Number(intervalRaw);
    if (!Number.isFinite(interval)) errors.interval = "Interval must be a number";
    else if (interval < 0.1) errors.interval = "Interval must be at least 0.1 s";
  }
  if (form.querySelector('input[name="payload-mode"]:checked').value === "template") {
    const t = form.elements["template"].value;
    if (!t.trim()) errors.template = "Template is required";
    else if (!t.includes("{{value}}")) errors.template = "Template must contain the {{value}} placeholder";
  }
  const type = form.elements["type"].value;
  if (type === "slider") {
    const num = (name) => Number(form.elements[name].value);
    if (form.elements["min"].value.trim() === "" || !Number.isFinite(num("min"))) errors.min = "Min is required";
    else if (form.elements["max"].value.trim() === "" || !Number.isFinite(num("max"))) errors.max = "Max is required";
    else if (num("min") >= num("max")) errors.min = "Min must be less than max";
    if (form.elements["step"].value.trim() === "" || !Number.isFinite(num("step"))) errors.step = "Step is required";
    else if (num("step") <= 0) errors.step = "Step must be greater than 0";
  } else if (type === "switch") {
    if (!form.elements["on-payload"].value.trim()) errors["on-payload"] = "On payload is required";
    if (!form.elements["off-payload"].value.trim()) errors["off-payload"] = "Off payload is required";
  }
  return errors;
}

function buildSensorPayload(form, isEdit) {
  const mode = form.querySelector('input[name="payload-mode"]:checked').value;
  const type = form.elements["type"].value;
  const payload = {
    name: form.elements["name"].value.trim(),
    type,
    topic: form.elements["topic"].value.trim(),
    interval: Number(form.elements["interval"].value),
    payload_mode: mode,
    enabled: form.elements["enabled"].checked,
  };
  if (mode === "template") payload.template = form.elements["template"].value;
  else if (isEdit) payload.template = null;
  if (type === "slider") {
    payload.min = Number(form.elements["min"].value);
    payload.max = Number(form.elements["max"].value);
    payload.step = Number(form.elements["step"].value);
    const unit = form.elements["unit"].value.trim();
    if (unit) payload.unit = unit;
    payload.orientation = form.elements["orientation"].value;
  } else if (type === "switch") {
    payload.on_payload = form.elements["on-payload"].value.trim();
    payload.off_payload = form.elements["off-payload"].value.trim();
  } else if (type === "byte") {
    payload.bit_labels = [
      form.elements["bit-label-7"].value.trim(),
      form.elements["bit-label-6"].value.trim(),
      form.elements["bit-label-5"].value.trim(),
      form.elements["bit-label-4"].value.trim(),
      form.elements["bit-label-3"].value.trim(),
      form.elements["bit-label-2"].value.trim(),
      form.elements["bit-label-1"].value.trim(),
      form.elements["bit-label-0"].value.trim(),
    ];
  }
  return payload;
}

function wireSensorModal(panel, mode, sensor) {
  const form = panel.querySelector("form");
  const typeFields = panel.querySelector('[data-role="type-fields"]');
  const templateWrap = panel.querySelector("#template-wrap");
  const typeSel = form.elements["type"];
  const submit = form.querySelector('[data-testid="submit-sensor"]');
  const snapshotTypeValues = () => {
    const out = {};
    for (const name of ["min", "max", "step", "unit", "on-payload", "off-payload",
      "orientation", "bit-label-7", "bit-label-6", "bit-label-5", "bit-label-4",
      "bit-label-3", "bit-label-2", "bit-label-1", "bit-label-0"]) {
      const el = form.elements[name];
      if (el) out[name] = el.value;
    }
    return out;
  };
  const clearError = (event) => { if (event.target.dataset.field) setFieldError(form, event.target.dataset.field, ""); };
  typeSel.addEventListener("change", () => { typeFields.innerHTML = typeFieldsHtml(typeSel.value, snapshotTypeValues()); });
  form.querySelectorAll('input[name="payload-mode"]').forEach((radio) =>
    radio.addEventListener("change", () => { templateWrap.classList.toggle("hidden", radio.value !== "template"); })
  );
  form.addEventListener("input", clearError);
  form.addEventListener("change", clearError);
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    const errors = validateSensor(form);
    const keys = Object.keys(errors);
    if (keys.length) { for (const key of keys) setFieldError(form, key, errors[key]); return; }
    const url = mode === "add" ? API + "/sensors" : API + "/sensors/" + encodeURIComponent(sensor.id);
    const method = mode === "add" ? "POST" : "PUT";
    submit.disabled = true;
    fetch(url, {
      method,
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(buildSensorPayload(form, mode === "edit")),
    })
      .then(async (res) => {
        if (res.ok) { closeOverlay(); toast(mode === "add" ? "Sensor added" : "Sensor updated", "success"); }
        else toast(pydanticBrief(await apiErrorText(res)) || "Request failed (" + res.status + ")", "error");
      })
      .catch(() => toast("Network error — server unreachable", "error"))
      .finally(() => { submit.disabled = false; });
  });
}

function mqttModalHtml(broker) {
  modalSeq += 1;
  return headerRow("MQTT settings", "mqtt-title-" + modalSeq) +
    `<form class="space-y-4 px-5 py-4" novalidate>
      ${field("Host", "host", `<input id="host" name="host" type="text" data-field="host" data-autofocus value="${escapeHtml(broker.host ?? "localhost")}" class="${INPUT_CLS}" />`)}
      ${field("Port", "port", `<input id="port" name="port" type="number" step="1" min="1" max="65535" data-field="port" value="${broker.port ?? 1883}" class="${INPUT_CLS}" />`)}
      ${field("Username", "username", `<input id="username" name="username" type="text" data-field="username" value="${escapeHtml(broker.username ?? "")}" placeholder="Anonymous" autocomplete="off" class="${INPUT_CLS}" />`)}
      ${field("Password", "password", `<input id="password" name="password" type="password" data-field="password" value="" placeholder="Unchanged" autocomplete="new-password" class="${INPUT_CLS}" />`)}
      <label class="flex items-center gap-2 text-sm text-ink"><input type="checkbox" name="tls" data-field="tls" class="h-4 w-4 rounded accent-accent"${broker.tls ? " checked" : ""} /> Use TLS</label>
      <div class="flex justify-end gap-2 border-t border-line pt-4">
        <button type="button" data-action="cancel" class="${BTN_GHOST}">Cancel</button>
        <button type="submit" data-testid="submit-broker" class="${BTN_PRIMARY}">Save settings</button>
      </div></form>`;
}

function wireMqttModal(panel) {
  const form = panel.querySelector("form");
  const submit = form.querySelector('[data-testid="submit-broker"]');
  form.addEventListener("input", (event) => { if (event.target.dataset.field) setFieldError(form, event.target.dataset.field, ""); });
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    const errors = {};
    if (!form.elements["host"].value.trim()) errors.host = "Host is required";
    const port = Number(form.elements["port"].value);
    if (form.elements["port"].value.trim() === "" || !Number.isInteger(port) || port < 1 || port > 65535) errors.port = "Port must be a whole number from 1 to 65535";
    const keys = Object.keys(errors);
    if (keys.length) { for (const key of keys) setFieldError(form, key, errors[key]); return; }
    const payload = { host: form.elements["host"].value.trim(), port, tls: form.elements["tls"].checked };
    const username = form.elements["username"].value.trim();
    const password = form.elements["password"].value;
    if (username) payload.username = username;
    if (password) payload.password = password;
    submit.disabled = true;
    fetch(API + "/broker", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    })
      .then(async (res) => {
        if (res.ok) { closeOverlay(); toast("Broker settings saved", "success"); }
        else toast(pydanticBrief(await apiErrorText(res)) || "Request failed (" + res.status + ")", "error");
      })
      .catch(() => toast("Network error — server unreachable", "error"))
      .finally(() => { submit.disabled = false; });
  });
}

function deleteModalHtml(sensor) {
  modalSeq += 1;
  return headerRow("Delete sensor", "delete-title-" + modalSeq) +
    `<div class="space-y-4 px-5 py-4">
      <p class="text-sm text-ink">Delete “${escapeHtml(sensor.name)}”?</p>
      <p class="text-xs text-faint">Topic <span class="font-mono">${escapeHtml(sensor.topic)}</span> will stop publishing. This cannot be undone.</p>
      <div class="flex justify-end gap-2 border-t border-line pt-4">
        <button type="button" data-action="cancel" data-autofocus class="${BTN_GHOST}">Cancel</button>
        <button type="button" data-testid="confirm-delete" class="${BTN_DANGER}">Delete</button>
      </div></div>`;
}

function wireDeleteModal(panel, sensor) {
  panel.querySelector('[data-testid="confirm-delete"]').addEventListener("click", () => {
    fetch(API + "/sensors/" + encodeURIComponent(sensor.id), { method: "DELETE" })
      .then((res) => {
        if (res.ok || res.status === 404) { closeOverlay(); toast("Sensor deleted", "success"); }
        else toast("Delete failed (" + res.status + ")", "error");
      })
      .catch(() => toast("Network error — server unreachable", "error"));
  });
}

export function openAddSensor() {
  openOverlay(sensorModalHtml("add", null), (panel) => wireSensorModal(panel, "add", null));
}

export function openEditSensor(sensor) {
  if (!sensor) return;
  openOverlay(sensorModalHtml("edit", sensor), (panel) => wireSensorModal(panel, "edit", sensor));
}

export function openMqttSettings() {
  fetch(API + "/broker")
    .then((res) => (res.ok ? res.json() : Promise.reject(new Error("broker fetch " + res.status))))
    .then((broker) => openOverlay(mqttModalHtml(broker), wireMqttModal))
    .catch(() => toast("Could not load broker settings — server unreachable", "error"));
}

export function openDeleteConfirm(sensor) {
  if (!sensor) return;
  openOverlay(deleteModalHtml(sensor), (panel) => wireDeleteModal(panel, sensor));
}
