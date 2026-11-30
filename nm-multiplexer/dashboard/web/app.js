"use strict";

// Trace data contains raw terminal bytes. Everything is put on the page with
// textContent (see el), never innerHTML, so it can't turn into markup.

const REFRESH_MS = 5000;
const TRACES_PER_OPERATION = 50;
const MAX_SPAN_ROWS = 300;
const POLL = "client.stats";

// The client polls /memory every 300ms, so asking Jaeger for "the latest
// traces" returns only polls. Instead we search one operation at a time,
// skipping these: they are either part of a poll, or child spans whose trace
// another search already finds. Any new operation is searched by default.
// stream.dial stays in: it ends on connect, so it finds sessions that are
// still open, whose client.stream span doesn't exist in Jaeger yet.
const SKIP = new Set([
  POLL, "HTTP GET", "server GET /memory", "server GET /stream",
  "middleware.capture", "encode.json", "stream.send", "stream.recv",
]);
const skipped = (op) => SKIP.has(op) || op.startsWith("handler.") || op.startsWith("client.request ");

// Attributes worth showing beside a span's name without opening it.
const PREVIEW = ["data.quoted", "output", "response.body", "url.full", "stream.id"];

const $ = (id) => document.getElementById(id);
const state = { traces: [], polls: [], selected: location.hash.slice(1), expanded: new Set(), allSpans: false };
let jaegerURL = "";
let requestNo = 0;
let timer;

function el(tag, props = {}, ...children) {
  const node = Object.assign(document.createElement(tag), props);
  node.append(...children);
  return node;
}
function svg(tag, attrs = {}, text = "") {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  node.textContent = text;
  return node;
}

// --- Loading -------------------------------------------------------------

async function getJSON(path, params = {}) {
  const res = await fetch(`${path}?${new URLSearchParams(params)}`);
  const body = await res.text();
  if (res.ok) return JSON.parse(body);
  // Jaeger answers 404 when a search matches nothing. Other 404s are real.
  if (res.status === 404 && body.includes("No traces found")) return {};
  let message = body.trim();
  try {
    const parsed = JSON.parse(body).error;
    message = parsed?.message ?? parsed ?? message;
  } catch { /* not JSON: show the text */ }
  throw new Error(`${message} (HTTP ${res.status})`);
}

function value(v = {}) {
  if (v.arrayValue) return JSON.stringify((v.arrayValue.values ?? []).map(value));
  if (v.kvlistValue) return JSON.stringify(attrs(v.kvlistValue.values));
  return String(Object.values(v)[0] ?? "");
}
const attrs = (list = []) => Object.fromEntries(list.map((a) => [a.key, value(a.value)]));

// Nanosecond timestamps don't fit in a JS number. BigInt keeps the precision
// that sub-microsecond spans need; times become numbers only as differences.
function readSpans(response, into) {
  for (const rs of response.result?.resourceSpans ?? []) {
    const service = attrs(rs.resource?.attributes)["service.name"] ?? "unknown";
    for (const scope of rs.scopeSpans ?? []) {
      for (const s of scope.spans ?? []) {
        if (!into.has(s.traceId)) into.set(s.traceId, new Map());
        into.get(s.traceId).set(s.spanId, {
          id: s.spanId, parent: s.parentSpanId, name: s.name, service,
          start: BigInt(s.startTimeUnixNano), end: BigInt(s.endTimeUnixNano),
          attrs: attrs(s.attributes), events: s.events ?? [], links: s.links ?? [],
          failed: s.status?.code === 2 || s.status?.code === "STATUS_CODE_ERROR",
          message: s.status?.message ?? "",
        });
      }
    }
  }
}

function buildTrace(id, spanMap) {
  const spans = [...spanMap.values()].sort((a, b) => (a.start < b.start ? -1 : a.start > b.start ? 1 : 0));
  const start = spans[0].start;
  const end = spans.reduce((max, s) => (s.end > max ? s.end : max), spans[0].end);
  const root = spans.find((s) => !s.parent);
  // No root span yet: the session is still open, or its client was killed.
  const name = root?.name ?? (spans.some((s) => s.name.startsWith("stream.")) ? "client.stream" : spans[0].name);
  return {
    id, spans, start, end, name, open: !root,
    ms: Number(end - start) / 1e6,
    at: Number(start / 1000000n),
    errors: spans.filter((s) => s.failed).length,
    text: [id, ...spans.flatMap((s) => [s.name, s.message, ...Object.values(s.attrs)])].join("\n").toLowerCase(),
  };
}

async function refresh() {
  clearTimeout(timer);
  const mine = ++requestNo; // a newer refresh makes this one stale
  $("content").classList.add("loading");
  try {
    const now = new Date();
    const search = (service, operation, depth) => getJSON("/api/v3/traces", {
      "query.service_name": service,
      "query.operation_name": operation,
      "query.start_time_min": new Date(now - $("range").value * 60000).toISOString(),
      "query.start_time_max": now.toISOString(),
      "query.search_depth": depth,
    });

    const services = ((await getJSON("/api/v3/services")).services ?? []).filter((s) => s.startsWith("nmux-"));
    const searches = (await Promise.all(services.map(async (service) => {
      const { operations = [] } = await getJSON("/api/v3/operations", { service });
      return [...new Set(operations.map((o) => o.name))].filter((op) => !skipped(op)).map((op) => [service, op]);
    }))).flat();
    const [pollResult, ...results] = await Promise.all([
      services.includes("nmux-client") ? search("nmux-client", POLL, 20) : {},
      ...searches.map(([service, op]) => search(service, op, TRACES_PER_OPERATION)),
    ]);
    if (mine !== requestNo) return;

    const build = (responses) => {
      const byTrace = new Map();
      responses.forEach((r) => readSpans(r, byTrace));
      return [...byTrace].map(([id, spans]) => buildTrace(id, spans)).sort((a, b) => b.at - a.at);
    };
    state.traces = build(results).filter((t) => t.name !== POLL);
    state.polls = build([pollResult]);
    $("error").hidden = true;
    $("updated").textContent = `Updated ${now.toLocaleTimeString()}`;
    render();
  } catch (err) {
    if (mine !== requestNo) return;
    $("error").textContent = `${err.message} Any traces below are from the last successful refresh.`;
    $("error").hidden = false;
    $("updated").textContent = "Not updating";
  } finally {
    if (mine === requestNo) {
      $("content").classList.remove("loading");
      schedule();
    }
  }
}

function schedule() {
  clearTimeout(timer);
  if ($("live").checked && !document.hidden) timer = setTimeout(refresh, REFRESH_MS);
}

// --- Formatting ----------------------------------------------------------

function duration(ms) {
  if (ms < 1) return `${Math.round(ms * 1000)} µs`;
  if (ms < 1000) return `${ms.toFixed(ms < 10 ? 2 : 0)} ms`;
  if (ms < 60000) return `${(ms / 1000).toFixed(1)} s`;
  const s = Math.round(ms / 1000);
  return s < 3600 ? `${Math.floor(s / 60)}m ${s % 60}s` : `${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m`;
}
const when = (ms) => new Date(ms).toLocaleString([], { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit" });
const traceLength = (t) => (t.open ? "No end yet" : duration(t.ms));
const spanCount = (t) => `${t.spans.length.toLocaleString()} span${t.spans.length === 1 ? "" : "s"}`;
const serviceClass = (s) => (s === "nmux-client" ? "client" : s === "nmux-server" ? "server" : "");

// --- Rendering -----------------------------------------------------------

function render() {
  const available = $("polls").checked ? [...state.traces, ...state.polls].sort((a, b) => b.at - a.at) : state.traces;

  const kind = $("kind").value;
  const kinds = [...new Set([...available.map((t) => t.name), ...(kind ? [kind] : [])])].sort();
  $("kind").replaceChildren(
    el("option", { value: "", textContent: "All types" }),
    ...kinds.map((k) => el("option", { value: k, textContent: k })),
  );
  $("kind").value = kind;

  const text = $("search").value.trim().toLowerCase();
  const shown = available.filter((t) =>
    (!kind || t.name === kind) && (!$("errors").checked || t.errors) && (!text || t.text.includes(text)));

  // Show the newest trace until you pick one (the pick is kept in the URL).
  const current = shown.find((t) => t.id === state.selected) ?? shown[0];
  renderTiles(shown);
  renderTimeline(shown, current);
  renderList(shown, current);
  renderDetail(current);
}

function renderTiles(traces) {
  const tile = (label, number, note) => el("div", { className: "tile" },
    el("span", { className: "muted", textContent: label }),
    el("strong", { textContent: number }),
    el("span", { className: "muted", textContent: note }));
  const failed = traces.filter((t) => t.errors).length;
  const sessions = traces.filter((t) => t.name === "client.stream");
  const open = sessions.filter((t) => t.open).length;
  const times = state.polls.map((t) => t.ms).sort((a, b) => a - b);
  const pollErrors = state.polls.filter((t) => t.errors).length;
  $("tiles").replaceChildren(
    tile("Traces", traces.length.toLocaleString(), `Up to ${TRACES_PER_OPERATION} per operation`),
    tile("Failed", failed.toLocaleString(), failed ? "Traces with at least one failed span" : "No failed spans"),
    tile("Sessions", sessions.length.toLocaleString(), open ? `${open} with no end recorded` : "All have ended"),
    tile("Typical status poll", times.length ? duration(times[Math.floor(times.length / 2)]) : "–",
      times.length ? `Median of ${times.length} sampled in this range, ${pollErrors} failed; not filtered` : "No polls in this range"),
  );
}

function renderTimeline(traces, current) {
  const box = $("timeline");
  hideTooltip();
  if (!traces.length) return box.replaceChildren(emptyMessage());

  const lanes = [...new Set(traces.map((t) => t.name))].sort();
  const width = Math.max(box.clientWidth, 300);
  const left = Math.min(170, width * 0.35), right = width - 24, laneHeight = 32;
  const bottom = lanes.length * laneHeight;
  let min = Math.min(...traces.map((t) => t.at));
  let max = Math.max(...traces.map((t) => t.at + t.ms));
  const pad = Math.max((max - min) * 0.02, 500);
  min -= pad; max += pad;
  const x = (t) => left + ((t - min) / (max - min)) * (right - left);

  const chart = svg("svg", { viewBox: `0 0 ${width} ${bottom + 28}`, height: bottom + 28, role: "img",
    "aria-label": "Traces over time by type. The Traces list below has the same data." });
  const narrow = width < 500;
  const ticks = narrow ? 1 : width < 800 ? 2 : 4;
  for (let i = 0; i <= ticks; i++) {
    const t = min + ((max - min) * i) / ticks;
    chart.append(svg("line", { class: "grid", x1: x(t), x2: x(t), y1: 0, y2: bottom }));
    const label = max - min > 86400000
      ? new Date(t).toLocaleString([], { month: "short", day: "numeric", ...(narrow ? {} : { hour: "2-digit", minute: "2-digit" }) })
      : new Date(t).toLocaleTimeString();
    chart.append(svg("text", { x: x(t), y: bottom + 20, "text-anchor": i === 0 ? "start" : i === ticks ? "end" : "middle" }, label));
  }
  lanes.forEach((name, i) => {
    const fits = Math.floor((left - 12) / 7);
    const label = svg("text", { x: 0, y: i * laneHeight + 20 }, name.length > fits ? `${name.slice(0, fits - 1)}…` : name);
    label.append(svg("title", {}, name));
    chart.append(label);
  });

  // Oldest first, so newer traces are drawn on top.
  const marks = [...traces].reverse().map((t) => {
    const lane = lanes.indexOf(t.name);
    const w = Math.max(x(t.at + t.ms) - x(t.at), 8);
    const classes = ["mark", t.errors && "failed", t === current && "selected"].filter(Boolean).join(" ");
    const node = svg("rect", { class: classes, x: x(t.at), y: lane * laneHeight + 10, width: w, height: 12, rx: 4 });
    chart.append(node);
    if (t.errors) chart.append(svg("text", { class: "cross", x: x(t.at) + w + 3, y: lane * laneHeight + 20 }, "✕"));
    return { t, lane, node, from: x(t.at), to: x(t.at) + w };
  });

  // The nearest mark in the pointer's lane counts as the target, within 24px.
  const nearest = (event) => {
    const r = chart.getBoundingClientRect();
    const px = ((event.clientX - r.left) / r.width) * width;
    const lane = Math.floor((event.clientY - r.top) / laneHeight);
    let best, bestDistance = 24;
    for (const m of marks) {
      const distance = Math.max(m.from - px, px - m.to, 0);
      if (m.lane === lane && distance <= bestDistance) { best = m; bestDistance = distance; }
    }
    return best;
  };
  const clear = () => { marks.forEach((m) => m.node.classList.remove("hover")); hideTooltip(); };
  chart.addEventListener("pointermove", (event) => {
    clear();
    const m = nearest(event);
    if (!m) return;
    m.node.classList.add("hover");
    showTooltip(event, traceLength(m.t), m.t.name, when(m.t.at),
      `${spanCount(m.t)}${m.t.errors ? `, ${m.t.errors} failed` : ""}`);
  });
  chart.addEventListener("pointerleave", clear);
  chart.addEventListener("click", (event) => { const m = nearest(event); if (m) select(m.t.id); });
  box.replaceChildren(chart);
}

function showTooltip(event, main, ...lines) {
  const tip = $("tooltip");
  tip.replaceChildren(el("strong", { textContent: main }), ...lines.map((l) => el("div", { className: "muted", textContent: l })));
  tip.hidden = false;
  tip.style.left = `${Math.max(8, Math.min(event.clientX + 14, innerWidth - tip.offsetWidth - 8))}px`;
  tip.style.top = `${Math.max(8, Math.min(event.clientY + 14, innerHeight - tip.offsetHeight - 8))}px`;
}
function hideTooltip() { $("tooltip").hidden = true; }

function emptyMessage() {
  const filtered = $("kind").value || $("search").value || $("errors").checked;
  return el("p", { className: "muted", textContent: filtered
    ? "No traces match these filters."
    : "No traces in this time range. Run the client, or choose a longer range." });
}

// Rebuilding a list drops keyboard focus; put it back on the same item.
function replaceKeepingFocus(box, ...nodes) {
  const key = box.contains(document.activeElement) ? document.activeElement.dataset.key : undefined;
  box.replaceChildren(...nodes);
  if (key) [...box.querySelectorAll("[data-key]")].find((n) => n.dataset.key === key)?.focus({ preventScroll: true });
}

function renderList(traces, current) {
  if (!traces.length) return $("list").replaceChildren(emptyMessage());
  replaceKeepingFocus($("list"), ...traces.map((t) => {
    const row = el("button", { type: "button", className: "trace", onclick: () => select(t.id) },
      el("span", { className: "name", textContent: t.name }),
      el("span", { className: "num", textContent: traceLength(t) }),
      el("span", { className: "muted", textContent: when(t.at) }),
      el("span", { className: t.errors ? "muted bad" : "muted", textContent: t.errors ? `${t.errors} failed` : spanCount(t) }));
    row.dataset.key = t.id;
    row.setAttribute("aria-pressed", String(t === current));
    return row;
  }));
}

function select(id) {
  if (id !== state.selected) {
    state.expanded.clear();
    state.allSpans = false;
  }
  state.selected = id;
  history.replaceState(null, "", `#${id}`);
  render();
}

// Depth-first order, so each span sits right under its parent. Spans whose
// parent isn't in Jaeger (an open session) start at the top level.
function inTreeOrder(spans) {
  const ids = new Set(spans.map((s) => s.id));
  const children = new Map();
  for (const s of spans) {
    const parent = ids.has(s.parent) ? s.parent : "";
    if (!children.has(parent)) children.set(parent, []);
    children.get(parent).push(s);
  }
  const rows = [];
  const visit = (parent, depth) => {
    for (const span of children.get(parent) ?? []) {
      rows.push({ span, depth });
      visit(span.id, depth + 1);
    }
  };
  visit("", 0);
  return rows;
}

function renderDetail(t) {
  const box = $("detail");
  if (!t) return box.replaceChildren(el("h2", { textContent: "Trace" }), emptyMessage());

  const nodes = [
    el("h2", { textContent: t.name }),
    el("p", { className: "muted" },
      `${when(t.at)} · ${traceLength(t)} · ${spanCount(t)} · `, el("code", { textContent: t.id.slice(0, 16) }), " · ",
      el("a", { href: `${jaegerURL}/trace/${t.id}`, target: "_blank", rel: "noreferrer", textContent: "Open in Jaeger ↗" })),
  ];
  if (t.open) {
    nodes.push(el("p", { textContent:
      "This trace's first span hasn't reached Jaeger. Either it's still running, or the client was killed before it could send it." }));
  }
  nodes.push(el("div", { className: "legend" }, ...[...new Set(t.spans.map((s) => s.service))].sort().map((s) =>
    el("span", {}, el("span", { className: `swatch ${serviceClass(s)}` }), s))));

  const rows = inTreeOrder(t.spans);
  const visible = state.allSpans ? rows : rows.slice(0, MAX_SPAN_ROWS);
  for (const { span, depth } of visible) nodes.push(...spanRow(t, span, depth));
  if (visible.length < rows.length) {
    nodes.push(el("button", { type: "button", className: "more",
      textContent: `Show all ${rows.length.toLocaleString()} spans`,
      onclick: () => { state.allSpans = true; renderDetail(t); } }));
  }
  replaceKeepingFocus(box, ...nodes);
}

function spanRow(t, s, depth) {
  const open = state.expanded.has(s.id);
  const total = Number(t.end - t.start) || 1;
  const offset = (Number(s.start - t.start) / total) * 100;
  const ms = Number(s.end - s.start) / 1e6;

  const label = el("span", { className: s.failed ? "label bad" : "label" }, s.name);
  label.style.paddingLeft = `${Math.min(depth, 8) * 14}px`;
  const preview = PREVIEW.map((k) => s.attrs[k]).find(Boolean);
  if (preview) label.append(el("code", { textContent: preview.slice(0, 80) }));

  const bar = el("span", { className: `bar ${serviceClass(s.service)}` });
  // Very short spans are drawn 4px wide; the min() keeps them in the track.
  bar.style.left = `min(${offset}%, 100% - 4px)`;
  bar.style.width = `${((ms * 1e6) / total) * 100}%`;

  const row = el("button", { type: "button", className: "span", title: `${s.name} (${s.service})`,
    onclick: () => {
      if (!state.expanded.delete(s.id)) state.expanded.add(s.id);
      renderDetail(t);
    } },
    label, el("span", { className: "track" }, bar), el("span", { className: "num", textContent: duration(ms) }));
  row.dataset.key = s.id;
  row.setAttribute("aria-expanded", String(open));
  return open ? [row, spanInfo(t, s)] : [row];
}

function spanInfo(t, s) {
  const table = (entries) => el("dl", {}, ...entries.flatMap(([k, v]) => [
    el("dt", { textContent: k }), el("dd", {}, el("pre", { textContent: v }))]));
  const sinceStart = (nano) => `+${duration(Number(nano - t.start) / 1e6)}`;

  const info = el("div", { className: "info" }, table([
    ["Service", s.service],
    ["Starts at", sinceStart(s.start)],
    ...(s.failed ? [["Error", s.message || "Failed, with no message"]] : []),
    ...Object.entries(s.attrs),
  ]));
  for (const e of s.events) {
    info.append(
      el("p", {}, el("strong", { textContent: e.name }), ` ${sinceStart(BigInt(e.timeUnixNano))}`),
      table(Object.entries(attrs(e.attributes))));
  }
  for (const link of s.links) {
    info.append(el("p", {}, "Linked trace: ",
      el("a", { href: `${jaegerURL}/trace/${link.traceId}`, target: "_blank", rel: "noreferrer", textContent: link.traceId.slice(0, 16) })));
  }
  return info;
}

// --- Start ---------------------------------------------------------------

$("filters").addEventListener("submit", (event) => event.preventDefault());
$("range").addEventListener("change", refresh);
$("live").addEventListener("change", () => ($("live").checked ? refresh() : schedule()));
for (const id of ["kind", "errors", "polls"]) $(id).addEventListener("change", render);
$("search").addEventListener("input", render);
// Hidden tabs don't refresh; catch up when the tab is shown again.
document.addEventListener("visibilitychange", () => (!document.hidden && $("live").checked ? refresh() : schedule()));
addEventListener("resize", render);

getJSON("/config.json").then((config) => {
  jaegerURL = config.jaegerURL.replace(/\/$/, "");
  $("jaeger").href = jaegerURL;
}).catch(() => { $("jaeger").hidden = true; }).finally(refresh);
